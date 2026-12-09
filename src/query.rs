use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, StringArray, UInt8Array, UInt32Array, new_null_array,
};
use datafusion::arrow::compute::{SortOptions, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session as CatalogSession;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::logical_expr::execution_props::ExecutionProps;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalSortExpr, create_physical_expr};
use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ExecutionPlan, Partitioning, PlanProperties, SendableRecordBatchStream, Statistics,
};
use datafusion::prelude::DataFrame;
use futures::{Stream, StreamExt};
use slatedb::KeyValue;

use crate::job::{JobStatus, JobStatusKind, JobView, ListingSegment};
use crate::job_store_shard::{JobStoreShard, TenantStatusCounterScanRange};

/// Error surfaced when a statement exceeds its configured deadline. It travels
/// out of the scan stream as a `DataFusionError::External` so the gRPC layer can
/// downcast it and map to `DEADLINE_EXCEEDED` (rather than a generic internal error).
#[derive(Debug)]
pub struct StatementTimeout {
    pub timeout: std::time::Duration,
}

impl std::fmt::Display for StatementTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Query exceeded statement timeout of {} ms",
            self.timeout.as_millis()
        )
    }
}

impl std::error::Error for StatementTimeout {}

/// Wrap a record-batch stream so each poll is bounded by an absolute deadline.
/// When the deadline elapses the stream yields a single
/// `DataFusionError::External(StatementTimeout)` and ends. Dropping the wrapped
/// stream at that point drops the underlying scan cursor, so the scan actually
/// stops — this is the defense that turns a timed-out query into no work rather
/// than a background zombie.
pub fn stream_with_deadline(
    inner: SendableRecordBatchStream,
    deadline: tokio::time::Instant,
    timeout: std::time::Duration,
) -> SendableRecordBatchStream {
    let schema = inner.schema();
    let stream = async_stream::try_stream! {
        let mut inner = inner;
        loop {
            match tokio::time::timeout_at(deadline, inner.next()).await {
                Ok(Some(item)) => yield item?,
                Ok(None) => break,
                Err(_) => {
                    Err(DataFusionError::External(Box::new(StatementTimeout { timeout })))?;
                }
            }
        }
    };
    Box::pin(RecordBatchStreamAdapter::new(schema, Box::pin(stream)))
}

/// Boxed per-key extractor mapping an index key to an optional `(tenant, id)`
/// pair, mirroring the `ControlFlow` contract of `scan_collect`'s `extract`
/// closure so streaming scans can early-exit (`Break`) and skip (`Continue(None)`).
type PairExtractor = Box<dyn Fn(&[u8]) -> ControlFlow<(), Option<(String, String)>> + Send>;

/// An inclusive-start / exclusive-end key range for a range scan.
type KeyRange = (Vec<u8>, Vec<u8>);

/// Map any displayable error into a DataFusion execution error.
fn exec_err(e: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(e.to_string())
}

/// Default key-chunk size for streaming scans of bounded auxiliary keyspaces
/// (holder entries, task-queue entries) whose scanners collect the whole range.
const DEFAULT_SCAN_CHUNK: usize = 1024;

/// Shared utility to get the EXPLAIN plan for a query.
/// Used by both ShardQueryEngine and ClusterQueryEngine.
pub async fn explain_dataframe(ctx: &SessionContext, query: &str) -> DfResult<String> {
    let df = ctx.sql(query).await?;
    let explain_df = df.explain(false, false)?;
    let batches = explain_df.collect().await?;

    let mut output = String::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            for col in 0..batch.num_columns() {
                if let Some(arr) = batch.column(col).as_any().downcast_ref::<StringArray>()
                    && !arr.is_null(row)
                {
                    output.push_str(arr.value(row));
                    output.push('\n');
                }
            }
        }
    }
    Ok(output)
}

/// Represents a query engine over a single `JobStoreShard` using Apache DataFusion.
///
/// This is the low-level query engine used by gRPC handlers to query individual shards.
/// For cluster-wide queries, use `ClusterQueryEngine` instead.
pub struct ShardQueryEngine {
    ctx: SessionContext,
}

/// Information about filters pushed down to the scan
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushedFilters {
    pub filters: Vec<String>,
}

impl std::fmt::Debug for ShardQueryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ShardQueryEngine")
    }
}

impl ShardQueryEngine {
    pub fn new(shard: Arc<JobStoreShard>, table_name: &str) -> DfResult<Self> {
        let ctx = SessionContext::new();

        // Register jobs table
        let jobs_schema = JobsScanner::base_schema();
        let jobs_scanner: ScannerRef = Arc::new(JobsScanner {
            shard: Arc::clone(&shard),
        });
        let jobs_provider = Arc::new(SiloTableProvider::new(jobs_schema, jobs_scanner));
        ctx.register_table(table_name, jobs_provider)?;

        // Register queues table for concurrency queue data
        let queues_schema = QueuesScanner::base_schema();
        let queues_scanner: ScannerRef = Arc::new(QueuesScanner {
            shard: Arc::clone(&shard),
        });
        let queues_provider = Arc::new(SiloTableProvider::new(queues_schema, queues_scanner));
        ctx.register_table("queues", queues_provider)?;

        // Register tenant_counts table for pre-computed per-tenant status counters
        let tenant_counts_schema = TenantCountsScanner::base_schema();
        let tenant_counts_scanner: ScannerRef = Arc::new(TenantCountsScanner {
            shard: Arc::clone(&shard),
        });
        let tenant_counts_provider = Arc::new(SiloTableProvider::new(
            tenant_counts_schema,
            tenant_counts_scanner,
        ));
        ctx.register_table("tenant_counts", tenant_counts_provider)?;

        // Register queue_counts table for pre-computed per-queue concurrency counters
        let queue_counts_schema = QueueCountsScanner::base_schema();
        let queue_counts_scanner: ScannerRef = Arc::new(QueueCountsScanner {
            shard: Arc::clone(&shard),
        });
        let queue_counts_provider = Arc::new(SiloTableProvider::new(
            queue_counts_schema,
            queue_counts_scanner,
        ));
        ctx.register_table("queue_counts", queue_counts_provider)?;

        // Register tasks table for debugging the internal task queue
        let tasks_schema = TasksScanner::base_schema();
        let tasks_scanner: ScannerRef = Arc::new(TasksScanner {
            shard: Arc::clone(&shard),
        });
        let tasks_provider = Arc::new(SiloTableProvider::new(tasks_schema, tasks_scanner));
        ctx.register_table("tasks", tasks_provider)?;

        // Register floating_refresh_tasks table over the refresh index
        let refresh_schema = FloatingRefreshTasksScanner::base_schema();
        let refresh_scanner: ScannerRef = Arc::new(FloatingRefreshTasksScanner {
            shard: Arc::clone(&shard),
        });
        let refresh_provider = Arc::new(SiloTableProvider::new(refresh_schema, refresh_scanner));
        ctx.register_table("floating_refresh_tasks", refresh_provider)?;

        Ok(Self { ctx })
    }

    pub async fn sql(&self, query: &str) -> DfResult<DataFrame> {
        self.ctx.sql(query).await
    }

    /// Get the EXPLAIN plan for a query to inspect optimization strategies
    pub async fn explain(&self, query: &str) -> DfResult<String> {
        explain_dataframe(&self.ctx, query).await
    }

    /// Get the physical execution plan for a query to inspect what filters were pushed down
    ///
    /// This is useful for testing to verify that predicate pushdown is working correctly.
    ///
    /// # Example
    /// ```ignore
    /// let plan = sql.get_physical_plan("SELECT * FROM jobs WHERE id = 'foo'").await?;
    /// let filters = ShardQueryEngine::extract_pushed_filters(&plan).expect("filters");
    /// assert!(filters.filters.iter().any(|f| f.contains("id")));
    /// ```
    pub async fn get_physical_plan(&self, query: &str) -> DfResult<Arc<dyn ExecutionPlan>> {
        let df = self.ctx.sql(query).await?;
        df.create_physical_plan().await
    }

    /// Extract pushed down filters from a physical plan (helper for testing)
    ///
    /// Returns the filters that were pushed down to our custom scan operator.
    /// This lets you verify that DataFusion is properly utilizing predicate pushdown
    /// instead of doing full table scans.
    pub fn extract_pushed_filters(plan: &Arc<dyn ExecutionPlan>) -> Option<PushedFilters> {
        // Try to downcast to our SiloExecutionPlan
        if let Some(silo_plan) = plan.as_any().downcast_ref::<SiloExecutionPlan>() {
            let filters: Vec<String> = silo_plan.filters.iter().map(|f| format!("{}", f)).collect();
            return Some(PushedFilters { filters });
        }

        // Recursively check children
        for child in plan.children() {
            if let Some(filters) = Self::extract_pushed_filters(child) {
                return Some(filters);
            }
        }

        None
    }

    /// Extract the actual pushed down filter expressions from a physical plan.
    ///
    /// Returns the `Expr` objects that DataFusion passed to our scan operator after
    /// query optimization. Used with `parse_jobs_scan_strategy` in tests to verify
    /// that the correct index-backed scan path is selected for a given query.
    pub fn extract_pushed_filter_exprs(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<Expr>> {
        if let Some(silo_plan) = plan.as_any().downcast_ref::<SiloExecutionPlan>() {
            return Some(silo_plan.filters.clone());
        }
        for child in plan.children() {
            if let Some(exprs) = Self::extract_pushed_filter_exprs(child) {
                return Some(exprs);
            }
        }
        None
    }
}

/// A scanner's planning-time decision for one scan. Scanners that dispatch
/// between several paths store their choice here so that execution and
/// EXPLAIN follow the same decision the planner made.
pub trait ScanPath: std::fmt::Debug + Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;
}

/// Placeholder for scanners with a single path.
#[derive(Debug)]
struct NoScanPath;

impl ScanPath for NoScanPath {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// One column of the ordering a scan path guarantees on its output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderingColumn {
    pub name: String,
    pub descending: bool,
}

/// The resolved decision carried on a plan from planning to execution.
/// Cheap to clone: plans are cloned by DataFusion's optimizer passes.
#[derive(Debug, Clone)]
pub struct ScanDecision {
    path: Arc<dyn ScanPath>,
    /// The output ordering the path guarantees, by projected column name;
    /// empty when the path promises none. Nulls sort last, which is
    /// immaterial while every ordering column is non-nullable.
    output_ordering: Vec<OrderingColumn>,
    /// Whether the path enforces a pushed-down fetch itself. A path that
    /// ignores its limit must leave this false, since the planner removes the
    /// limit node above a plan that accepts a fetch.
    accepts_fetch: bool,
}

impl ScanDecision {
    pub fn new(path: impl ScanPath) -> Self {
        Self {
            path: Arc::new(path),
            output_ordering: Vec::new(),
            accepts_fetch: false,
        }
    }

    /// The decision for a scanner with a single path.
    pub fn single_path() -> Self {
        Self::new(NoScanPath)
    }

    /// Declare the ordering the path guarantees and that it enforces a
    /// pushed-down fetch.
    pub fn ordered_with_fetch(mut self, output_ordering: Vec<OrderingColumn>) -> Self {
        self.output_ordering = output_ordering;
        self.accepts_fetch = true;
        self
    }

    /// The scanner-specific decision, if it is of type `T`.
    pub fn downcast<T: ScanPath>(&self) -> Option<&T> {
        self.path.as_any().downcast_ref::<T>()
    }

    pub fn output_ordering(&self) -> &[OrderingColumn] {
        &self.output_ordering
    }

    pub fn accepts_fetch(&self) -> bool {
        self.accepts_fetch
    }
}

/// Scan trait for table scanners.
/// Implementors provide streaming access to table data with filter pushdown.
pub trait Scan: std::fmt::Debug + Send + Sync + 'static {
    /// Resolve the path this scan will take for the given projection, filters,
    /// and limit. Called once at planning time; the plan hands the result to
    /// `scan` and `describe`, so a decision never changes between planning and
    /// execution.
    fn resolve(
        &self,
        _projection: &SchemaRef,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> ScanDecision {
        ScanDecision::single_path()
    }

    fn scan(
        &self,
        decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream;

    /// Describe the scan strategy for EXPLAIN output. Returns a human-readable
    /// description of what index/scan path will be used for the given filters.
    fn describe(
        &self,
        _decision: &ScanDecision,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> String {
        "CustomScan".to_string()
    }

    /// Classify each filter as Exact (fully handled by the scan) or Inexact.
    /// Returning Exact prevents DataFusion from adding a post-filter FilterExec,
    /// which enables LIMIT pushdown into the scan.
    /// Default: all Inexact (safe fallback).
    fn classify_filters(&self, _filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
        vec![TableProviderFilterPushDown::Inexact; _filters.len()]
    }
}

/// Reference to a scanner implementing the Scan trait
pub type ScannerRef = Arc<dyn Scan>;

// Implementation of the DataFusion TableProvider trait for all our scanners.
#[derive(Debug)]
struct SiloTableProvider {
    schema: SchemaRef,
    scanner: ScannerRef,
}

impl SiloTableProvider {
    fn new(schema: SchemaRef, scanner: ScannerRef) -> Self {
        Self { schema, scanner }
    }
    fn schema_ref(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[async_trait::async_trait]
impl TableProvider for SiloTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema_ref()
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn CatalogSession,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let projected_schema = match projection {
            Some(p) => SchemaRef::new(self.schema.project(p)?),
            None => self.schema_ref(),
        };
        Ok(Arc::new(SiloExecutionPlan::new(
            projected_schema,
            filters,
            limit,
            Arc::clone(&self.scanner),
        )))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(self.scanner.classify_filters(filters))
    }

    fn statistics(&self) -> Option<Statistics> {
        None
    }
}

#[derive(Debug, Clone)]
struct SiloExecutionPlan {
    projected_schema: SchemaRef,
    scanner: ScannerRef,
    limit: Option<usize>,
    filters: Vec<Expr>,
    /// The scanner's path decision, resolved once when the plan is built.
    decision: ScanDecision,
    plan_properties: PlanProperties,
}

impl SiloExecutionPlan {
    fn new(
        projected_schema: SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
        scanner: ScannerRef,
    ) -> Self {
        let decision = scanner.resolve(&projected_schema, filters, limit);
        // Declare the path's ordering only when every ordering column is in
        // the projected schema: a subset that omits the leading column is not
        // an ordering of the stream, and a query that needs the order
        // projects the columns.
        let ordering: Vec<PhysicalSortExpr> = decision
            .output_ordering()
            .iter()
            .filter_map(|c| {
                let expr = col(&c.name, &projected_schema).ok()?;
                Some(PhysicalSortExpr::new(
                    expr,
                    SortOptions {
                        descending: c.descending,
                        nulls_first: false,
                    },
                ))
            })
            .collect();
        let eq = if !ordering.is_empty() && ordering.len() == decision.output_ordering().len() {
            EquivalenceProperties::new_with_orderings(projected_schema.clone(), [ordering])
        } else {
            EquivalenceProperties::new(projected_schema.clone())
        };
        let props = PlanProperties::new(
            eq,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            projected_schema,
            scanner,
            limit,
            filters: filters.to_vec(),
            decision,
            plan_properties: props,
        }
    }
}

impl ExecutionPlan for SiloExecutionPlan {
    fn name(&self) -> &str {
        "SiloExecutionPlan"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.projected_schema.clone()
    }
    fn properties(&self) -> &PlanProperties {
        &self.plan_properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        new_children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !new_children.is_empty() {
            return Err(DataFusionError::Execution(
                "SiloExecutionPlan does not support children".to_string(),
            ));
        }
        Ok(self)
    }
    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let batch_size = context.session_config().batch_size();
        Ok(self.scanner.scan(
            &self.decision,
            self.projected_schema.clone(),
            &self.filters,
            batch_size,
            self.limit,
        ))
    }
    fn statistics(&self) -> DfResult<Statistics> {
        Ok(Statistics::default())
    }
    fn fetch(&self) -> Option<usize> {
        if self.decision.accepts_fetch() {
            self.limit
        } else {
            None
        }
    }
    /// Accept a pushed-down fetch (skip plus limit) on paths that enforce
    /// their limit. The planner removes the limit node above the returned
    /// plan, so every other path returns `None` and keeps its limit operator.
    /// The path, ordering, filters, and plan properties are unchanged; the
    /// limit becomes the tighter of the two.
    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        if !self.decision.accepts_fetch() {
            return None;
        }
        let limit = match (self.limit, fetch) {
            (Some(current), Some(new)) => Some(current.min(new)),
            (current, new) => current.or(new),
        };
        Some(Arc::new(Self {
            limit,
            ..self.clone()
        }))
    }
}

impl DisplayAs for SiloExecutionPlan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                let desc = self
                    .scanner
                    .describe(&self.decision, &self.filters, self.limit);
                write!(f, "SiloExecutionPlan: {}", desc)
            }
        }
    }
}

/// Represents the scan strategy chosen for a jobs query based on pushed-down filters.
/// This is the resolved dispatch decision: which index/scan method will be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobsScanStrategy {
    /// Lookup a single job by exact ID
    ExactId { tenant: Option<String>, id: String },
    /// Scan the metadata index for an exact key=value match
    MetadataExact {
        tenant: Option<String>,
        key: String,
        value: String,
        /// A lower bound on the job id (`id > x` or `id >= x`). The metadata
        /// index orders a value's entries by job id, so a tenant-scoped scan
        /// starts at the bound instead of the value's first entry: a caller
        /// paging by id never rereads the entries before its cursor.
        id_lower: Option<IdLowerBound>,
    },
    /// Scan the metadata index for a key with a value prefix
    MetadataPrefix {
        tenant: Option<String>,
        key: String,
        prefix: String,
    },
    /// Scan the status/time index for a specific status
    Status {
        tenant: Option<String>,
        status: QueryStatusFilter,
    },
    /// Union of per-status index range scans for a multi-status predicate
    /// (a literal IN-list or an OR of equalities on status_kind). Tenant-gated:
    /// without a tenant filter a union would make N full index passes where a
    /// FullScan makes one, so it is never selected tenant-less.
    StatusUnion {
        tenant: String,
        statuses: Vec<QueryStatusFilter>,
    },
    /// Walk the status-segmented enqueue-time index: one arm per listed
    /// segment (and per priority within it), merged into enqueue order. Chosen
    /// only on a shard whose listing index is at version 2, for a
    /// tenant-scoped filter set with a pure status predicate, a priority pin,
    /// or both.
    ListingIndex {
        tenant: String,
        /// The parsed status predicate, in predicate order; empty when the
        /// filter set has none. Classification matches the original predicate
        /// against this list.
        statuses: Vec<QueryStatusFilter>,
        /// The segments the status list resolves to; every segment when
        /// there is no status predicate.
        segments: Vec<ListingSegment>,
        /// The `priority = <value>` pin, when present. A value outside the
        /// priority domain yields no arms.
        priority: Option<i64>,
        /// The `current_attempt` pin that narrowed the status list to one
        /// Scheduled segment. Carried only beside a status predicate made up
        /// solely of Waiting and Scheduled.
        attempt: Option<AttemptPin>,
        /// Which Scheduled-segment rows the virtual status keeps.
        split: ClockSplit,
    },
    /// Full scan (no index-backed filter)
    FullScan { tenant: Option<String> },
}

/// A lower bound on the job id taken from an `id > x` or `id >= x` predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdLowerBound {
    pub id: String,
    pub inclusive: bool,
}

impl IdLowerBound {
    /// Keep the tighter of two lower bounds: the larger id, and when the ids
    /// are equal the exclusive one.
    fn tighten(self, other: IdLowerBound) -> IdLowerBound {
        match self.id.cmp(&other.id) {
            std::cmp::Ordering::Greater => self,
            std::cmp::Ordering::Less => other,
            std::cmp::Ordering::Equal => IdLowerBound {
                inclusive: self.inclusive && other.inclusive,
                ..self
            },
        }
    }
}

/// Parse `id > '<literal>'` or `id >= '<literal>'` (either operand order) into
/// a lower bound on the job id.
fn parse_id_lower_bound(expr: &Expr) -> Option<IdLowerBound> {
    let (col, op, id) = parse_string_comparison_filter(expr)?;
    if col.rsplit('.').next() != Some("id") {
        return None;
    }
    match op {
        StringComparisonOp::Gt => Some(IdLowerBound {
            id,
            inclusive: false,
        }),
        StringComparisonOp::GtEq => Some(IdLowerBound {
            id,
            inclusive: true,
        }),
        _ => None,
    }
}

/// Which rows of the two Scheduled segments a listing keeps, decided per
/// entry from its next-attempt time against the query's clock snapshot. Rows
/// of every other segment always pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockSplit {
    /// Every row of every listed segment.
    None,
    /// Scheduled rows whose next attempt is at or before the snapshot.
    Waiting,
    /// Scheduled rows whose next attempt is after the snapshot.
    Future,
}

/// Whether a Scheduled status with `next_attempt_starts_after_ms` reads as
/// Waiting at `now_ms`: its next attempt is due, or it has no recorded time.
fn scheduled_is_waiting(next_attempt_starts_after_ms: Option<i64>, now_ms: i64) -> bool {
    next_attempt_starts_after_ms.is_none_or(|t| t <= now_ms)
}

impl ClockSplit {
    /// Whether a row of `segment` with `next_attempt_starts_after_ms` from its
    /// entry value passes the split at `now_ms`.
    fn keeps(
        self,
        segment: ListingSegment,
        next_attempt_starts_after_ms: Option<i64>,
        now_ms: i64,
    ) -> bool {
        let scheduled = matches!(
            segment,
            ListingSegment::ScheduledFirst | ListingSegment::ScheduledRetry
        );
        match self {
            ClockSplit::None => true,
            _ if !scheduled => true,
            ClockSplit::Waiting => scheduled_is_waiting(next_attempt_starts_after_ms, now_ms),
            ClockSplit::Future => !scheduled_is_waiting(next_attempt_starts_after_ms, now_ms),
        }
    }
}

/// A `current_attempt` conjunct that selects one Scheduled segment:
/// `current_attempt = 1` for first attempts, `current_attempt > 1` or
/// `current_attempt >= 2` for retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptPin {
    First,
    Retry,
}

impl AttemptPin {
    fn segment(self) -> ListingSegment {
        match self {
            AttemptPin::First => ListingSegment::ScheduledFirst,
            AttemptPin::Retry => ListingSegment::ScheduledRetry,
        }
    }
}

impl std::fmt::Display for AttemptPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AttemptPin::First => write!(f, "first"),
            AttemptPin::Retry => write!(f, "retry"),
        }
    }
}

impl std::fmt::Display for ClockSplit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClockSplit::None => write!(f, "none"),
            ClockSplit::Waiting => write!(f, "waiting"),
            ClockSplit::Future => write!(f, "future"),
        }
    }
}

impl std::fmt::Display for JobsScanStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobsScanStrategy::ListingIndex {
                tenant,
                statuses,
                segments,
                priority,
                attempt,
                split,
            } => {
                let statuses = statuses
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                let segments = segments
                    .iter()
                    .map(|s| format!("{s:?}"))
                    .collect::<Vec<_>>()
                    .join(",");
                write!(
                    f,
                    "ListingIndex(tenant={:?}, statuses=[{}], segments=[{}], priority={}, attempt={}, split={})",
                    tenant,
                    statuses,
                    segments,
                    priority.map_or_else(|| "none".to_string(), |p| p.to_string()),
                    attempt.map_or_else(|| "none".to_string(), |a| a.to_string()),
                    split
                )
            }
            JobsScanStrategy::ExactId { tenant, id } => {
                write!(f, "ExactId(tenant={:?}, id={:?})", tenant, id)
            }
            JobsScanStrategy::MetadataExact {
                tenant,
                key,
                value,
                id_lower,
            } => {
                write!(
                    f,
                    "MetadataExact(tenant={:?}, key={:?}, value={:?}",
                    tenant, key, value
                )?;
                if let Some(bound) = id_lower {
                    let op = if bound.inclusive { ">=" } else { ">" };
                    write!(f, ", id{}{:?}", op, bound.id)?;
                }
                write!(f, ")")
            }
            JobsScanStrategy::MetadataPrefix {
                tenant,
                key,
                prefix,
            } => {
                write!(
                    f,
                    "MetadataPrefix(tenant={:?}, key={:?}, prefix={:?})",
                    tenant, key, prefix
                )
            }
            JobsScanStrategy::Status { tenant, status } => {
                write!(f, "Status(tenant={:?}, status={})", tenant, status)
            }
            JobsScanStrategy::StatusUnion { tenant, statuses } => {
                let statuses = statuses
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                write!(
                    f,
                    "StatusUnion(tenant={:?}, statuses=[{}])",
                    tenant, statuses
                )
            }
            JobsScanStrategy::FullScan { tenant } => {
                write!(f, "FullScan(tenant={:?})", tenant)
            }
        }
    }
}

/// Classify jobs table filters without a shard in hand, as the cluster query
/// engine does: the listing-index strategy is never chosen, so pins stay
/// Inexact.
pub fn classify_jobs_filters(filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
    classify_jobs_filters_with(filters, false)
}

/// Classify jobs table filters against the strategy they parse to.
/// `listing_index` says whether the shard's listing index is at version 2,
/// which admits the `ListingIndex` strategy and makes its pins Exact.
pub fn classify_jobs_filters_with(
    filters: &[&Expr],
    listing_index: bool,
) -> Vec<TableProviderFilterPushDown> {
    // Strip table qualifiers from filter expressions before parsing the strategy,
    // because supports_filters_pushdown receives qualified names (e.g. "jobs.tenant")
    // while parse_jobs_scan_strategy expects unqualified names ("tenant").
    let unqualified_filters: Vec<Expr> = filters.iter().map(|f| unqualify_expr(f)).collect();
    let strategy = parse_jobs_scan_strategy_with(&unqualified_filters, listing_index);

    unqualified_filters
        .iter()
        .map(|f| classify_filter_pushdown(f, &strategy))
        .collect()
}

/// Strip table qualifiers from column references in an expression.
/// Converts e.g. `jobs.tenant = 'X'` to `tenant = 'X'`.
fn unqualify_expr(expr: &Expr) -> Expr {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => Expr::BinaryExpr(BinaryExpr {
            left: Box::new(unqualify_expr(left)),
            op: *op,
            right: Box::new(unqualify_expr(right)),
        }),
        Expr::InList(inlist) => Expr::InList(datafusion::logical_expr::expr::InList {
            expr: Box::new(unqualify_expr(&inlist.expr)),
            list: inlist.list.iter().map(unqualify_expr).collect(),
            negated: inlist.negated,
        }),
        Expr::Column(col) => Expr::Column(datafusion::common::Column::new_unqualified(&col.name)),
        other => other.clone(),
    }
}

/// Determine if a filter expression is Exact (fully handled) for the given strategy.
/// A filter is Exact only when the chosen scan guarantees correct results without
/// re-applying it; everything else stays Inexact so DataFusion adds a post-filter.
///
/// Status predicates are matched against the strategy they produced: a status
/// equality is Exact only under the single-status strategy for that same status,
/// and a multi-status predicate (IN / OR-of-equalities) is Exact only when it is
/// the union the strategy actually scans. When several status predicates are
/// ANDed, only the one driving the scan is Exact — the rest must be re-applied,
/// never silently dropped.
fn classify_filter_pushdown(
    expr: &Expr,
    strategy: &JobsScanStrategy,
) -> TableProviderFilterPushDown {
    use TableProviderFilterPushDown::{Exact, Inexact};
    // A pin is Exact only under the listing-index strategy that carries its
    // value: every path that strategy can take applies it inside the scan.
    if let Some(value) = parse_priority_pin(expr) {
        return match strategy {
            JobsScanStrategy::ListingIndex {
                priority: Some(pinned),
                ..
            } if *pinned == value => Exact,
            _ => Inexact,
        };
    }
    if let Some(pin) = parse_attempt_pin(expr) {
        return match strategy {
            JobsScanStrategy::ListingIndex {
                attempt: Some(carried),
                ..
            } if *carried == pin => Exact,
            _ => Inexact,
        };
    }
    // A tenant-scoped metadata filter is answered by the index range its
    // strategy walks: an entry exists for every (key, value) pair a job
    // carries, so membership and prefix tests on the index are the predicate
    // itself. Without a tenant the strategy walks every job record and the
    // predicate stays a post-filter.
    if let Some((k, v)) =
        parse_metadata_eq_filter(expr).or_else(|| parse_metadata_contains_filter(expr))
    {
        return match strategy {
            JobsScanStrategy::MetadataExact {
                tenant: Some(_),
                key,
                value,
                ..
            } if *key == k && *value == v => Exact,
            _ => Inexact,
        };
    }
    // An id lower bound is answered by where a tenant-scoped metadata scan
    // starts, when it is the bound the strategy carries. Any other bound
    // (looser, or under another strategy) is re-applied.
    if let Some(bound) = parse_id_lower_bound(expr) {
        return match strategy {
            JobsScanStrategy::MetadataExact {
                tenant: Some(_),
                id_lower: Some(carried),
                ..
            } if *carried == bound => Exact,
            _ => Inexact,
        };
    }
    if let Some((k, p)) = parse_metadata_prefix_filter(expr) {
        return match strategy {
            JobsScanStrategy::MetadataPrefix {
                tenant: Some(_),
                key,
                prefix,
            } if *key == k && *prefix == p => Exact,
            _ => Inexact,
        };
    }
    if let Some((col, val)) = parse_eq_filter(expr) {
        let col_name = col.rsplit('.').next().unwrap_or(&col);
        return match (col_name, strategy) {
            // An equality is Exact only when its value is the one the strategy
            // actually planned — with conflicting duplicates (tenant='a' AND
            // tenant='b') last-write-wins picks one, and the loser must stay an
            // Inexact post-filter rather than being silently dropped.
            ("tenant", _) if strategy_tenant(strategy) == Some(val.as_str()) => Exact,
            // ExactId with tenant: direct pair construction answers both filters.
            // Without tenant it falls back to scan_all_jobs + in-memory filter.
            (
                "id",
                JobsScanStrategy::ExactId {
                    tenant: Some(_),
                    id,
                },
            ) if *id == val => Exact,
            ("status_kind", JobsScanStrategy::Status { status, .. })
                if parse_status_kind(&val) == Some(*status) =>
            {
                Exact
            }
            ("status_kind", JobsScanStrategy::ListingIndex { statuses, .. })
                if statuses.len() == 1 && parse_status_kind(&val) == Some(statuses[0]) =>
            {
                Exact
            }
            _ => Inexact,
        };
    }
    if let Some(statuses) = parse_multi_status_predicate(expr) {
        return match strategy {
            JobsScanStrategy::StatusUnion {
                statuses: chosen, ..
            }
            | JobsScanStrategy::ListingIndex {
                statuses: chosen, ..
            } if *chosen == statuses => Exact,
            // A one-element predicate collapses to the single-status strategy.
            JobsScanStrategy::Status { status, .. }
                if statuses.len() == 1 && statuses[0] == *status =>
            {
                Exact
            }
            _ => Inexact,
        };
    }
    Inexact
}

/// Whether the strategy's scan applies `expr` itself, so the scan need not
/// re-apply it. Every Exact classification qualifies. So does the id a
/// tenant-less exact-id scan matches while walking every job, which it
/// reports Inexact so DataFusion re-checks it.
fn strategy_applies(expr: &Expr, strategy: &JobsScanStrategy) -> bool {
    if classify_filter_pushdown(expr, strategy) == TableProviderFilterPushDown::Exact {
        return true;
    }
    match strategy {
        JobsScanStrategy::ExactId { tenant: None, id } => {
            parse_eq_filter(expr).is_some_and(|(col, val)| col == "id" && *id == val)
        }
        _ => false,
    }
}

/// Whether any filter is a priority or attempt pin. Paths that cannot apply
/// a pin inside their scan refuse filter sets containing one.
fn filters_contain_pin(filters: &[Expr]) -> bool {
    filters
        .iter()
        .any(|f| parse_priority_pin(f).is_some() || parse_attempt_pin(f).is_some())
}

/// The tenant a strategy's scan is actually scoped to, if any.
fn strategy_tenant(strategy: &JobsScanStrategy) -> Option<&str> {
    match strategy {
        JobsScanStrategy::ExactId { tenant, .. }
        | JobsScanStrategy::MetadataExact { tenant, .. }
        | JobsScanStrategy::MetadataPrefix { tenant, .. }
        | JobsScanStrategy::Status { tenant, .. }
        | JobsScanStrategy::FullScan { tenant } => tenant.as_deref(),
        JobsScanStrategy::StatusUnion { tenant, .. }
        | JobsScanStrategy::ListingIndex { tenant, .. } => Some(tenant),
    }
}

/// Parse filters into a strategy without a shard in hand: the listing-index
/// strategy is never chosen.
pub fn parse_jobs_scan_strategy(filters: &[Expr]) -> JobsScanStrategy {
    parse_jobs_scan_strategy_with(filters, false)
}

/// Parse DataFusion filter expressions into a scan strategy. `listing_index`
/// says whether the shard's listing index is at version 2; when it is, a
/// tenant-scoped filter set with a pure status predicate, a priority pin, or
/// both parses to `ListingIndex` instead of the status strategies or a full
/// scan. Id and metadata filters rank ahead of it, as they rank ahead of the
/// status strategies.
pub fn parse_jobs_scan_strategy_with(filters: &[Expr], listing_index: bool) -> JobsScanStrategy {
    let mut tenant_filter: Option<String> = None;
    let mut status_filter: Option<QueryStatusFilter> = None;
    let mut multi_status_filter: Option<Vec<QueryStatusFilter>> = None;
    let mut state_shape_filter: Option<Vec<QueryStatusFilter>> = None;
    let mut id_filter: Option<String> = None;
    let mut metadata_filter: Option<(String, String)> = None;
    let mut metadata_prefix_filter: Option<(String, String)> = None;
    let mut priority_pin: Option<i64> = None;
    let mut attempt_pin: Option<AttemptPin> = None;
    let mut id_lower: Option<IdLowerBound> = None;

    for f in filters {
        if let Some(value) = parse_priority_pin(f) {
            priority_pin = Some(value);
        } else if let Some(pin) = parse_attempt_pin(f) {
            attempt_pin = Some(pin);
        } else if let Some((col, val)) = parse_eq_filter(f) {
            match col.as_str() {
                "tenant" => tenant_filter = Some(val),
                "status_kind" => status_filter = parse_status_kind(&val),
                "id" => id_filter = Some(val),
                _ => {}
            }
        } else if let Some(bound) = parse_id_lower_bound(f) {
            id_lower = Some(match id_lower {
                Some(current) => current.tighten(bound),
                None => bound,
            });
        } else if let Some(statuses) = parse_multi_status_predicate(f) {
            multi_status_filter = Some(statuses);
        } else if let Some(statuses) = parse_or_of_and_status_pins(f) {
            state_shape_filter = Some(statuses);
        } else if metadata_filter.is_none() && metadata_prefix_filter.is_none() {
            if let Some((k, v)) = parse_metadata_eq_filter(f) {
                metadata_filter = Some((k, v));
            } else if let Some((k, v)) = parse_metadata_contains_filter(f) {
                metadata_filter = Some((k, v));
            } else if let Some((k, v)) = parse_metadata_prefix_filter(f) {
                metadata_prefix_filter = Some((k, v));
            }
        }
    }

    if let Some(id) = id_filter {
        JobsScanStrategy::ExactId {
            tenant: tenant_filter,
            id,
        }
    } else if let Some((key, value)) = metadata_filter {
        JobsScanStrategy::MetadataExact {
            tenant: tenant_filter,
            key,
            value,
            id_lower,
        }
    } else if let Some((key, prefix)) = metadata_prefix_filter {
        JobsScanStrategy::MetadataPrefix {
            tenant: tenant_filter,
            key,
            prefix,
        }
    } else if listing_index
        && let Some(listing) = listing_index_strategy(
            tenant_filter.as_deref(),
            status_filter,
            multi_status_filter.as_deref(),
            state_shape_filter.is_some(),
            priority_pin,
            attempt_pin,
        )
    {
        listing
    } else if let Some(status) = status_filter {
        // When a single-status equality is ANDed with a multi-status predicate,
        // the equality drives the scan (its range is a subset of any union) and
        // the multi-status predicate stays an Inexact post-filter.
        JobsScanStrategy::Status {
            tenant: tenant_filter,
            status,
        }
    } else if let Some(statuses) = multi_status_filter.or(state_shape_filter) {
        // Pure multi-status predicates take precedence over residue-carrying
        // state shapes: their Exact classification saves the post-filter.
        match (statuses.len(), &tenant_filter) {
            // A one-element predicate is just the single-status strategy.
            (1, _) => JobsScanStrategy::Status {
                tenant: tenant_filter,
                status: statuses[0],
            },
            // Tenant-gated: a tenant-less union would make N full index passes
            // where a single FullScan makes one.
            (_, Some(tenant)) => JobsScanStrategy::StatusUnion {
                tenant: tenant.clone(),
                statuses,
            },
            (_, None) => JobsScanStrategy::FullScan {
                tenant: tenant_filter,
            },
        }
    } else {
        JobsScanStrategy::FullScan {
            tenant: tenant_filter,
        }
    }
}

/// The `ListingIndex` strategy for a tenant-scoped filter set on a version-2
/// shard, or `None` when the filter set parses to one of the other strategies: no tenant,
/// neither a pure status predicate nor a priority pin, or a state shape with
/// residue standing in for the status predicate.
///
/// A single equality drives the segment set ahead of an IN-list, as it drives
/// the status strategies, so the status list a flagless parse would mark
/// Exact is the one the arms enforce. A stored kind maps to its segment;
/// Waiting and Scheduled map to both Scheduled segments, narrowed to one by
/// an attempt pin, and set the clock split when the list holds only one of
/// them. An attempt pin beside any stored kind, or with no status predicate,
/// is not carried and stays a residual filter.
fn listing_index_strategy(
    tenant: Option<&str>,
    status: Option<QueryStatusFilter>,
    multi_status: Option<&[QueryStatusFilter]>,
    has_state_shape: bool,
    priority_pin: Option<i64>,
    attempt_pin: Option<AttemptPin>,
) -> Option<JobsScanStrategy> {
    let tenant = tenant?;
    let statuses: Vec<QueryStatusFilter> = match (status, multi_status) {
        (Some(status), _) => vec![status],
        (None, Some(statuses)) => statuses.to_vec(),
        (None, None) if has_state_shape || priority_pin.is_none() => return None,
        (None, None) => Vec::new(),
    };
    let only_scheduled = !statuses.is_empty()
        && statuses.iter().all(|s| {
            matches!(
                s,
                QueryStatusFilter::Waiting | QueryStatusFilter::FutureScheduled
            )
        });
    let attempt = attempt_pin.filter(|_| only_scheduled);
    let scheduled_segments: Vec<ListingSegment> = match attempt {
        Some(pin) => vec![pin.segment()],
        None => vec![
            ListingSegment::ScheduledFirst,
            ListingSegment::ScheduledRetry,
        ],
    };
    let mut segments: Vec<ListingSegment> = Vec::new();
    for status in &statuses {
        let add = match status {
            QueryStatusFilter::Stored(kind) => vec![stored_kind_segment(*kind)],
            QueryStatusFilter::Waiting | QueryStatusFilter::FutureScheduled => {
                scheduled_segments.clone()
            }
        };
        for segment in add {
            if !segments.contains(&segment) {
                segments.push(segment);
            }
        }
    }
    if statuses.is_empty() {
        segments.extend(ListingSegment::ALL);
    }
    let has_waiting = statuses.contains(&QueryStatusFilter::Waiting);
    let has_future = statuses.contains(&QueryStatusFilter::FutureScheduled);
    let split = match (has_waiting, has_future) {
        (true, false) => ClockSplit::Waiting,
        (false, true) => ClockSplit::Future,
        _ => ClockSplit::None,
    };
    Some(JobsScanStrategy::ListingIndex {
        tenant: tenant.to_string(),
        statuses,
        segments,
        priority: priority_pin,
        attempt,
        split,
    })
}

/// The segment a stored, non-Scheduled kind lists under. The Scheduled kind
/// is reached only through the virtual statuses, which split it.
fn stored_kind_segment(kind: JobStatusKind) -> ListingSegment {
    match kind {
        JobStatusKind::Scheduled => ListingSegment::ScheduledFirst,
        JobStatusKind::Running => ListingSegment::Running,
        JobStatusKind::Succeeded => ListingSegment::Succeeded,
        JobStatusKind::Failed => ListingSegment::Failed,
        JobStatusKind::Cancelled => ListingSegment::Cancelled,
    }
}

/// Parse a multi-status predicate on `status_kind`: a non-negated literal
/// IN-list, or an OR chain of pure `status_kind = '<literal>'` equalities.
/// Returns the per-element status filters in predicate order (deduped), or
/// None when the expression is any other shape — including any OR arm that is
/// not a pure status equality, or any element that is not a recognized status.
fn parse_multi_status_predicate(expr: &Expr) -> Option<Vec<QueryStatusFilter>> {
    let is_candidate = match expr {
        Expr::InList(inlist) => !inlist.negated,
        Expr::BinaryExpr(BinaryExpr { op, .. }) => *op == Operator::Or,
        _ => false,
    };
    if !is_candidate {
        return None;
    }
    let mut statuses = Vec::new();
    collect_multi_status(expr, &mut statuses)?;
    (!statuses.is_empty()).then_some(statuses)
}

/// Parse the state-filter shape: an OR chain where every arm pins `status_kind` —
/// directly (an equality, IN-list, or OR-of-equalities) or inside an AND group
/// alongside non-status residue (e.g. `current_attempt` predicates). Returns the
/// union of pinned statuses.
///
/// The residue is not answered by a union scan, so callers must keep the whole
/// predicate Inexact: the union only bounds which index ranges are visited.
/// Over-coverage (an arm with several pins unions them all) is safe under the
/// post-filter; an arm with no pin makes the shape unusable (returns None),
/// since its rows could live under any status.
fn parse_or_of_and_status_pins(expr: &Expr) -> Option<Vec<QueryStatusFilter>> {
    let is_or = matches!(
        expr,
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::Or,
            ..
        })
    );
    if !is_or {
        return None;
    }
    let mut statuses = Vec::new();
    collect_state_shape_arm(expr, &mut statuses)?;
    (!statuses.is_empty()).then_some(statuses)
}

/// Recursive worker for `parse_or_of_and_status_pins`: descends OR chains; each
/// arm is either a pure status pin or an AND group containing at least one pin.
fn collect_state_shape_arm(expr: &Expr, out: &mut Vec<QueryStatusFilter>) -> Option<()> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Or => {
            collect_state_shape_arm(left, out)?;
            collect_state_shape_arm(right, out)
        }
        Expr::BinaryExpr(BinaryExpr { op, .. }) if *op == Operator::And => {
            let mut conjuncts = Vec::new();
            flatten_and(expr, &mut conjuncts);
            let mut arm_pinned = false;
            for conjunct in conjuncts {
                let mut pin = Vec::new();
                if collect_multi_status(conjunct, &mut pin).is_some() && !pin.is_empty() {
                    arm_pinned = true;
                    for status in pin {
                        if !out.contains(&status) {
                            out.push(status);
                        }
                    }
                }
            }
            arm_pinned.then_some(())
        }
        // A bare arm must be a pure pin (equality or IN-list).
        other => collect_multi_status(other, out),
    }
}

/// Flatten an AND chain into its conjunct expressions.
fn flatten_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr
        && *op == Operator::And
    {
        flatten_and(left, out);
        flatten_and(right, out);
    } else {
        out.push(expr);
    }
}

/// Recursive worker for `parse_multi_status_predicate`: descends OR chains and
/// IN-lists, requiring every leaf to pin `status_kind` to a recognized status.
fn collect_multi_status(expr: &Expr, out: &mut Vec<QueryStatusFilter>) -> Option<()> {
    let mut push = |status: QueryStatusFilter| {
        if !out.contains(&status) {
            out.push(status);
        }
    };
    match expr {
        Expr::InList(inlist) if !inlist.negated => {
            let Expr::Column(col) = inlist.expr.as_ref() else {
                return None;
            };
            if col.name != "status_kind" {
                return None;
            }
            for item in &inlist.list {
                let Expr::Literal(s, _) = item else {
                    return None;
                };
                push(parse_status_kind(&literal_to_string(s)?)?);
            }
            Some(())
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Or => {
            collect_multi_status(left, out)?;
            collect_multi_status(right, out)
        }
        _ => {
            let (col, val) = parse_eq_filter(expr)?;
            let col_name = col.rsplit('.').next().unwrap_or(&col);
            if col_name != "status_kind" {
                return None;
            }
            push(parse_status_kind(&val)?);
            Some(())
        }
    }
}

/// Scanner for the jobs table - reads job data from a single shard.
pub struct JobsScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl JobsScanner {
    /// Create a new JobsScanner for the given shard
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }
}

impl std::fmt::Debug for JobsScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JobsScanner")
    }
}

impl JobsScanner {
    /// Get the base schema for the jobs table
    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("priority", DataType::UInt8, false),
            Field::new("enqueue_time_ms", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("status_kind", DataType::Utf8, true),
            Field::new("status_changed_at_ms", DataType::Int64, true),
            Field::new("task_group", DataType::Utf8, false),
            Field::new("current_attempt", DataType::UInt32, true),
            Field::new("next_attempt_starts_after_ms", DataType::Int64, true),
            // Arbitrary key/value metadata as Arrow Map<Utf8, Utf8>
            Field::new(
                "metadata",
                DataType::Map(
                    // entries struct: { key: Utf8 (non-null), value: Utf8 (nullable) }
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Utf8, true),
                        ])),
                        false,
                    )),
                    false,
                ),
                true,
            ),
            // Job-level limits (concurrency/rate/floating) serialized as a JSON array
            // of {limit_type, key, value} objects for display purposes.
            Field::new("limits", DataType::Utf8, true),
        ]))
    }
}

/// Captures what columns the DataFusion projection requires, so we can pick
/// the most efficient scan path and skip fetches we don't need.
struct ProjectionNeeds {
    /// Needs fields only in job_info: priority, enqueue_time_ms, payload, task_group, metadata
    need_job_info: bool,
    /// Needs fields available from the status/time index key: status_kind, status_changed_at_ms
    need_status_index_fields: bool,
    /// Needs fields only in the status record: current_attempt, next_attempt_starts_after_ms
    need_status_point_lookup: bool,
    /// Fast path: scan status/time index directly, no point-lookups required
    use_status_index_path: bool,
    /// ExactId with a tenant: must verify existence even without job_info columns
    needs_existence_check: bool,
}

impl ProjectionNeeds {
    fn need_any_status(&self) -> bool {
        self.need_status_index_fields || self.need_status_point_lookup
    }
}

fn analyze_projection(projection: &SchemaRef, strategy: &JobsScanStrategy) -> ProjectionNeeds {
    let need_job_info = projection.fields().iter().any(|f| {
        matches!(
            f.name().as_str(),
            "priority" | "enqueue_time_ms" | "payload" | "task_group" | "metadata" | "limits"
        )
    });
    // status_kind and status_changed_at_ms are encoded in the status/time index key, so
    // they can be read without an extra point-lookup into the status record.
    let need_status_index_fields = projection
        .fields()
        .iter()
        .any(|f| matches!(f.name().as_str(), "status_kind" | "status_changed_at_ms"));
    let need_status_point_lookup = projection.fields().iter().any(|f| {
        matches!(
            f.name().as_str(),
            "current_attempt" | "next_attempt_starts_after_ms"
        )
    });
    // When no job_info fields or status point-lookup fields are needed (including the
    // empty-projection case for COUNT(*)), scan the status/time index directly and skip
    // all get_jobs_batch / get_jobs_status_batch point-lookups.
    // Valid for FullScan (whole index prefix) and StatusUnion (per-status ranges of the
    // same index) — other strategies already have a bounded pair list.
    let use_status_index_path = !need_job_info
        && !need_status_point_lookup
        && matches!(
            strategy,
            JobsScanStrategy::FullScan { .. } | JobsScanStrategy::StatusUnion { .. }
        );
    // ExactId with a tenant synthesises the pair without scanning the DB, so we must
    // verify existence via get_jobs_batch even when job_info columns aren't projected.
    let needs_existence_check = matches!(
        strategy,
        JobsScanStrategy::ExactId {
            tenant: Some(_),
            ..
        }
    );
    ProjectionNeeds {
        need_job_info,
        need_status_index_fields,
        need_status_point_lookup,
        use_status_index_path,
        needs_existence_check,
    }
}

/// The physical path a jobs scan executes, chosen at planning time from the
/// strategy, the projection, the limit, and the shard's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobsScanPath {
    /// Empty-projection full-tenant scan with no LIMIT — the shape of
    /// `SELECT COUNT(*) FROM jobs WHERE tenant = ...`. Answers the row tally
    /// from the per-status counters (O(#statuses)) rather than walking an
    /// index. Shapes like `EXISTS`/`SELECT 1 ... LIMIT n` push a scan limit and
    /// want actual rows, not a (reconciler-lagged) counter tally, so they are
    /// excluded.
    CountFromCounters,
    /// Tenant-scoped scan whose projection needs only columns carried by the
    /// enqueue-time index key, on a shard whose index backfill has completed.
    /// Walks the tenant's index range newest-first with no point lookups.
    EnqueueTimeIndex,
    /// Listing-index strategy whose projection needs only columns carried by
    /// the status-segmented enqueue-time index key (or nothing, for a count).
    /// Walks one arm per segment and priority key-only, merged into
    /// `enqueue_time_ms DESC, id ASC`, with the pins and the clock split
    /// applied inside the scan.
    StatusEnqueueTimeIndex,
    /// Metadata strategy whose projection needs only columns carried by the
    /// metadata index entry (or nothing, for a count), on a shard whose
    /// listing index is at version 3. Walks the strategy's index range with
    /// no point lookups: the id comes from the key and the enqueue time from
    /// the value.
    MetadataIndex,
    /// Scan the status/time index directly, no point lookups: the projection
    /// needs only tenant, id, status_kind, or status_changed_at_ms.
    StatusIndex,
    /// Full scan streaming `job_info` in windows, merge-joined against
    /// `job_status` when a status column is projected.
    FullScanJoin,
    /// Index-backed `(tenant, id)` pairs hydrated by point lookups.
    JobPairs,
}

/// The jobs scanner's resolved decision for one plan.
#[derive(Debug, Clone)]
pub struct JobsScanDecision {
    pub strategy: JobsScanStrategy,
    pub path: JobsScanPath,
    /// The pushed-down predicates the strategy does not answer, re-applied
    /// inside the scan.
    pub residual: Option<ResidualFilter>,
}

/// Pushed-down predicates the chosen strategy does not answer.
///
/// DataFusion classifies pushdown per call and keeps the scan's earlier
/// filters when it pushes more, so a later optimizer pass can hand the
/// classifier one leftover predicate on its own. A lone status predicate then
/// parses to a status strategy and reads as Exact, and the Filter above the
/// scan is removed even though the scan's full filter set plans an id or
/// metadata lookup that never checks it. The scan therefore re-applies every
/// predicate its strategy does not answer, whether or not a FilterExec still
/// sits above it.
#[derive(Debug, Clone)]
pub struct ResidualFilter {
    /// Conjunction of the unanswered predicates, on unqualified columns.
    predicate: Expr,
    /// The projection the path scans: the plan's projection widened with
    /// every column the predicate reads.
    scan_schema: SchemaRef,
    /// Indices into `scan_schema` of the plan's projected columns.
    output: Vec<usize>,
}

impl ResidualFilter {
    /// The predicates in `filters` that `strategy` does not answer, with the
    /// scan projection they need; None when the strategy answers every one.
    fn new(projection: &SchemaRef, filters: &[Expr], strategy: &JobsScanStrategy) -> Option<Self> {
        let predicate = filters
            .iter()
            .filter(|f| !strategy_applies(f, strategy))
            .cloned()
            .reduce(Expr::and)?;
        let base = JobsScanner::base_schema();
        let mut fields: Vec<Field> = projection
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut referenced: Vec<&str> = predicate
            .column_refs()
            .into_iter()
            .map(|c| c.name.as_str())
            .collect();
        referenced.sort_unstable();
        for name in referenced {
            if fields.iter().any(|f| f.name() == name) {
                continue;
            }
            if let Ok(field) = base.field_with_name(name) {
                fields.push(field.clone());
            }
        }
        Some(Self {
            predicate,
            scan_schema: Arc::new(Schema::new(fields)),
            output: (0..projection.fields().len()).collect(),
        })
    }
}

impl ScanPath for JobsScanDecision {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Whether every projected column is carried by the enqueue-time index key.
/// An empty projection is not key-served: it is the COUNT(*) shape, which
/// keeps its own path.
fn projection_served_by_enqueue_time_index(projection: &SchemaRef) -> bool {
    !projection.fields().is_empty()
        && projection.fields().iter().all(|f| {
            matches!(
                f.name().as_str(),
                "shard_id" | "tenant" | "id" | "enqueue_time_ms"
            )
        })
}

/// Whether every projected column is carried by a metadata index entry (the
/// key holds the tenant and id, the value the enqueue time), or the
/// projection is empty (a count).
fn projection_served_by_metadata_index(projection: &SchemaRef) -> bool {
    projection.fields().iter().all(|f| {
        matches!(
            f.name().as_str(),
            "shard_id" | "tenant" | "id" | "enqueue_time_ms"
        )
    })
}

/// Whether every projected column is carried by the status-segmented
/// enqueue-time index key, or the projection is empty (a count).
fn projection_served_by_status_enqueue_time_index(projection: &SchemaRef) -> bool {
    projection.fields().iter().all(|f| {
        matches!(
            f.name().as_str(),
            "shard_id" | "tenant" | "id" | "enqueue_time_ms" | "status_kind" | "priority"
        )
    })
}

impl JobsScanner {
    fn resolve_jobs(
        &self,
        projection: &SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> JobsScanDecision {
        let filters: Vec<Expr> = filters.iter().map(unqualify_columns).collect();
        let strategy = parse_jobs_scan_strategy_with(
            &filters,
            self.shard.status_enqueue_time_index_complete(),
        );
        let residual = ResidualFilter::new(projection, &filters, &strategy);
        // A residual filters rows after the path emits them, so the path scans
        // the widened projection and cannot stop at the limit itself.
        let (projection, limit) = match &residual {
            Some(residual) => (&residual.scan_schema, None),
            None => (projection, limit),
        };
        let needs = analyze_projection(projection, &strategy);
        let tenant_full_scan = matches!(&strategy, JobsScanStrategy::FullScan { tenant: Some(_) });
        // Pins are Exact only under the listing-index strategy, whose paths
        // apply them inside the scan; no other key-only path may serve a
        // filter set that carries one.
        let pinned = filters_contain_pin(&filters);
        let counter_served = projection.fields().is_empty()
            && limit.is_none()
            && self.shard.count_from_status_counters
            && !pinned
            && counter_tally(&strategy).is_some();
        let tenant_metadata = matches!(
            &strategy,
            JobsScanStrategy::MetadataExact {
                tenant: Some(_),
                ..
            } | JobsScanStrategy::MetadataPrefix {
                tenant: Some(_),
                ..
            }
        );
        let path = if counter_served {
            JobsScanPath::CountFromCounters
        } else if matches!(strategy, JobsScanStrategy::ListingIndex { .. }) {
            if projection_served_by_status_enqueue_time_index(projection) {
                JobsScanPath::StatusEnqueueTimeIndex
            } else {
                JobsScanPath::JobPairs
            }
        } else if tenant_metadata
            && projection_served_by_metadata_index(projection)
            && self.shard.metadata_enqueue_time_index_complete()
            && !pinned
        {
            JobsScanPath::MetadataIndex
        } else if tenant_full_scan
            && projection_served_by_enqueue_time_index(projection)
            && self.shard.enqueue_time_index_complete()
            && !pinned
        {
            JobsScanPath::EnqueueTimeIndex
        } else if needs.use_status_index_path && !pinned {
            JobsScanPath::StatusIndex
        } else if needs.need_job_info && matches!(strategy, JobsScanStrategy::FullScan { .. }) {
            JobsScanPath::FullScanJoin
        } else {
            JobsScanPath::JobPairs
        };
        JobsScanDecision {
            strategy,
            path,
            residual,
        }
    }
}

impl Scan for JobsScanner {
    fn resolve(
        &self,
        projection: &SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> ScanDecision {
        let jobs = self.resolve_jobs(projection, filters, limit);
        let path = jobs.path;
        let metadata_exact = matches!(jobs.strategy, JobsScanStrategy::MetadataExact { .. });
        let decision = ScanDecision::new(jobs);
        match path {
            // The index range is walked in key order, which is exactly
            // `enqueue_time_ms DESC, id ASC`, and the stream stops at its
            // limit; the listing path merges its arms into that same order.
            JobsScanPath::EnqueueTimeIndex | JobsScanPath::StatusEnqueueTimeIndex => decision
                .ordered_with_fetch(vec![
                    OrderingColumn {
                        name: "enqueue_time_ms".to_string(),
                        descending: true,
                    },
                    OrderingColumn {
                        name: "id".to_string(),
                        descending: false,
                    },
                ]),
            // An exact-value metadata range holds one value's entries, which
            // sort by job id, and the path emits them in key order. A prefix
            // range spans several values, so its ids are not ordered.
            JobsScanPath::MetadataIndex if metadata_exact => {
                decision.ordered_with_fetch(vec![OrderingColumn {
                    name: "id".to_string(),
                    descending: false,
                }])
            }
            _ => decision,
        }
    }

    fn describe(&self, decision: &ScanDecision, _filters: &[Expr], limit: Option<usize>) -> String {
        let decision = Self::jobs_decision(decision);
        let mut desc = format!(
            "jobs[{}], limit={:?}, path={:?}",
            decision.strategy, limit, decision.path
        );
        if let Some(residual) = &decision.residual {
            desc.push_str(&format!(", residual=[{}]", residual.predicate));
        }
        desc
    }

    fn classify_filters(&self, filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
        classify_jobs_filters_with(filters, self.shard.status_enqueue_time_index_complete())
    }

    fn scan(
        &self,
        decision: &ScanDecision,
        projection: SchemaRef,
        _filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let JobsScanDecision {
            strategy,
            path,
            residual,
        } = Self::jobs_decision(decision);
        let shard = Arc::clone(&self.shard);
        // With a residual the path scans the widened projection with no limit;
        // the residual stream filters, projects back, and stops at the limit.
        let (scan_projection, scan_limit) = match &residual {
            Some(residual) => (Arc::clone(&residual.scan_schema), None),
            None => (Arc::clone(&projection), limit),
        };
        let needs = analyze_projection(&scan_projection, &strategy);

        // Each branch produces its own lazy `async_stream` generator that owns
        // the underlying scan cursor(s). Because nothing is spawned, dropping the
        // returned stream (statement timeout, client disconnect, LIMIT satisfied)
        // drops the cursor and stops the scan at its next `.await` — no zombies.
        let inner: Pin<Box<dyn Stream<Item = DfResult<RecordBatch>> + Send>> = match path {
            JobsScanPath::CountFromCounters => Box::pin(count_from_counters_stream(
                shard,
                scan_projection.clone(),
                strategy,
            )),
            JobsScanPath::EnqueueTimeIndex => Box::pin(enqueue_time_index_stream(
                shard,
                scan_projection.clone(),
                strategy,
                batch_size,
                scan_limit,
            )),
            JobsScanPath::StatusEnqueueTimeIndex => Box::pin(status_enqueue_time_index_stream(
                shard,
                scan_projection.clone(),
                strategy,
                batch_size,
                scan_limit,
            )),
            JobsScanPath::MetadataIndex => Box::pin(metadata_index_stream(
                shard,
                scan_projection.clone(),
                strategy,
                batch_size,
                scan_limit,
            )),
            JobsScanPath::StatusIndex => Box::pin(status_index_stream(
                shard,
                scan_projection.clone(),
                strategy,
                batch_size,
                scan_limit,
            )),
            JobsScanPath::FullScanJoin => Box::pin(fullscan_join_stream(
                shard,
                scan_projection.clone(),
                needs,
                strategy,
                batch_size,
                scan_limit,
            )),
            JobsScanPath::JobPairs => Box::pin(job_pairs_stream(
                shard,
                scan_projection.clone(),
                needs,
                strategy,
                batch_size,
                scan_limit,
            )),
        };

        let inner: Pin<Box<dyn Stream<Item = DfResult<RecordBatch>> + Send>> = match residual {
            Some(residual) => Box::pin(residual_stream(inner, residual, limit)),
            None => inner,
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, inner))
    }
}

impl JobsScanner {
    /// The plan's resolved decision. A plan is only ever executed by the
    /// scanner that resolved it, so any other decision type is a programming
    /// error.
    fn jobs_decision(decision: &ScanDecision) -> JobsScanDecision {
        decision
            .downcast::<JobsScanDecision>()
            .cloned()
            .expect("JobsScanner given another scanner's decision")
    }
}

/// Re-applies a residual predicate to a path's batches, projects the plan's
/// columns back out, and stops at the limit.
fn residual_stream(
    mut inner: Pin<Box<dyn Stream<Item = DfResult<RecordBatch>> + Send>>,
    residual: ResidualFilter,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let df_schema = DFSchema::try_from(Arc::clone(&residual.scan_schema))?;
        let predicate =
            create_physical_expr(&residual.predicate, &df_schema, &ExecutionProps::new())?;
        let mut remaining = limit;
        while let Some(batch) = inner.next().await {
            if remaining == Some(0) {
                break;
            }
            let batch = batch?;
            let mask = predicate.evaluate(&batch)?.into_array(batch.num_rows())?;
            let mask = mask
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "residual predicate {} did not evaluate to a boolean",
                        residual.predicate
                    ))
                })?;
            let kept = filter_record_batch(&batch, mask)?.project(&residual.output)?;
            let kept = match remaining {
                Some(n) if kept.num_rows() > n => kept.slice(0, n),
                _ => kept,
            };
            if let Some(n) = remaining.as_mut() {
                *n -= kept.num_rows();
            }
            if kept.num_rows() > 0 {
                yield kept;
            }
        }
    }
}

/// Strip table qualifiers from every column reference in an expression.
fn unqualify_columns(expr: &Expr) -> Expr {
    expr.clone()
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) if c.relation.is_some() => Transformed::yes(Expr::Column(
                    datafusion::common::Column::new_unqualified(c.name),
                )),
                other => Transformed::no(other),
            })
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| expr.clone())
}

/// Streams a tenant's enqueue-time index newest-first in bounded chunks,
/// emitting RecordBatches whose every column comes from the index key. No
/// point lookups: the index never holds an entry for a job whose `JOB_INFO`
/// is gone, so nothing needs hydrating or verifying.
fn enqueue_time_index_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let JobsScanStrategy::FullScan { tenant: Some(tenant) } = strategy else {
            return; // guarded by the resolver; nothing to emit otherwise
        };
        let shard_id = shard.name().to_string();
        let start = crate::keys::idx_enqueue_time_tenant_prefix(&tenant);
        let end = crate::keys::end_bound(&start);
        let mut cursor = shard
            .open_range_cursor(start, end, &crate::scan_options())
            .await
            .map_err(exec_err)?;
        let mut sent = 0usize;
        loop {
            if limit.is_some_and(|l| sent >= l) {
                break;
            }
            // The cursor counts every key it pulls, so never pull more than
            // the LIMIT still needs.
            let want = limit.map_or(batch_size, |l| batch_size.min(l - sent));
            let chunk = cursor.next_kv_chunk(want).await.map_err(exec_err)?;
            if chunk.is_empty() {
                break;
            }
            let mut rows: Vec<(String, String, i64)> = Vec::with_capacity(chunk.len());
            for kv in &chunk {
                let Some(p) = crate::keys::parse_enqueue_time_index_key(&kv.key)
                    .filter(|p| !p.job_id.is_empty())
                else {
                    continue;
                };
                let enqueue_time_ms = p.enqueue_time_ms();
                rows.push((p.tenant, p.job_id, enqueue_time_ms));
            }
            if rows.is_empty() {
                continue;
            }
            if let Some(l) = limit {
                rows.truncate(l - sent);
            }
            let batch = build_enqueue_time_index_batch(&projection, &shard_id, &rows)?;
            sent += batch.num_rows();
            yield batch;
        }
    }
}

fn build_enqueue_time_index_batch(
    projection: &SchemaRef,
    shard_id: &str,
    rows: &[(String, String, i64)],
) -> DfResult<RecordBatch> {
    let n = rows.len();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.fields().len());
    for f in projection.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "shard_id" => Arc::new(StringArray::from(vec![shard_id; n])),
            "tenant" => Arc::new(StringArray::from(
                rows.iter().map(|(t, _, _)| t.as_str()).collect::<Vec<_>>(),
            )),
            "id" => Arc::new(StringArray::from(
                rows.iter()
                    .map(|(_, id, _)| id.as_str())
                    .collect::<Vec<_>>(),
            )),
            "enqueue_time_ms" => Arc::new(Int64Array::from(
                rows.iter().map(|(_, _, t)| *t).collect::<Vec<_>>(),
            )),
            _ => new_null_array(f.data_type(), n),
        };
        cols.push(col);
    }
    RecordBatch::try_new(Arc::clone(projection), cols)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// Streams the metadata index range a tenant-scoped metadata strategy
/// selects, in bounded chunks, emitting RecordBatches whose every column
/// comes from the index key or its value. On a version-3 shard every entry
/// carries its job's enqueue time and points at a job that exists, so
/// nothing needs hydrating. An entry whose value lacks the enqueue time is
/// hydrated by point lookup when the projection needs it, and dropped when
/// its job is gone.
fn metadata_index_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let Some(tenant) = strategy_tenant(&strategy).map(str::to_string) else {
            return; // guarded by the resolver; nothing to emit otherwise
        };
        let shard_id = shard.name().to_string();
        let need_enqueue_time = projection
            .fields()
            .iter()
            .any(|f| f.name() == "enqueue_time_ms");
        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();
        let (start, end, extractor) = single_pairs_scan_plan(&strategy, now_ms)?;
        let mut cursor = shard
            .open_range_cursor(start, end, &crate::scan_options())
            .await
            .map_err(exec_err)?;
        let mut sent = 0usize;
        let mut done = false;
        while !done {
            if limit.is_some_and(|l| sent >= l) {
                break;
            }
            // The cursor counts every key it pulls, so never pull more than
            // the LIMIT still needs.
            let want = limit.map_or(batch_size, |l| batch_size.min(l - sent));
            let chunk = cursor.next_kv_chunk(want).await.map_err(exec_err)?;
            if chunk.is_empty() {
                break;
            }
            let mut rows: Vec<(String, String, i64)> = Vec::with_capacity(chunk.len());
            // Rows whose entry carries no enqueue time, to hydrate.
            let mut unvalued: Vec<usize> = Vec::new();
            for kv in &chunk {
                match extractor(&kv.key) {
                    ControlFlow::Continue(Some((tenant, job_id))) => {
                        let enqueue_time_ms = crate::keys::MetadataIndexValue::decode(&kv.value)
                            .and_then(|v| v.enqueue_time_ms);
                        if enqueue_time_ms.is_none() && need_enqueue_time {
                            unvalued.push(rows.len());
                        }
                        rows.push((tenant, job_id, enqueue_time_ms.unwrap_or_default()));
                    }
                    ControlFlow::Continue(None) => {}
                    ControlFlow::Break(()) => {
                        done = true;
                        break;
                    }
                }
            }
            if !unvalued.is_empty() {
                let ids: Vec<String> = unvalued.iter().map(|&i| rows[i].1.clone()).collect();
                if let Some(metrics) = &shard.metrics {
                    metrics.record_query_point_lookups(shard.name(), ids.len() as u64);
                }
                let jobs = shard.get_jobs_batch(&tenant, &ids).await.map_err(exec_err)?;
                let mut gone: Vec<usize> = Vec::new();
                for i in unvalued {
                    match jobs.get(&rows[i].1) {
                        Some(view) => rows[i].2 = view.enqueue_time_ms(),
                        None => gone.push(i),
                    }
                }
                for i in gone.into_iter().rev() {
                    rows.remove(i);
                }
            }
            if rows.is_empty() {
                continue;
            }
            if let Some(l) = limit {
                rows.truncate(l - sent);
            }
            let batch = if projection.fields().is_empty() {
                make_empty_projection_batch(&projection, rows.len())?
            } else {
                build_enqueue_time_index_batch(&projection, &shard_id, &rows)?
            };
            sent += batch.num_rows();
            yield batch;
        }
    }
}

/// One decoded listing entry: a status-segmented enqueue-time index entry,
/// or a moved-start entry read as the `ScheduledFirst` row it stands beside.
struct ListingRow {
    inverted_enqueue_time: u64,
    job_id: String,
    segment: ListingSegment,
    priority: u8,
    enqueue_time_ms: i64,
    next_attempt_starts_after_ms: Option<i64>,
}

/// The index a listing range reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListingSource {
    /// The status-segmented enqueue-time index.
    Segments,
    /// The moved-start list, whose entries are `ScheduledFirst` jobs.
    MovedStart,
}

impl ListingSource {
    /// The row an entry of this source's range lists, or `None` for an entry
    /// whose key or value does not parse.
    fn decode(self, key: &[u8], value: &[u8]) -> Option<ListingRow> {
        let next_attempt_starts_after_ms =
            crate::keys::StatusEnqueueTimeIndexValue::decode(value)?.next_attempt_starts_after_ms;
        match self {
            ListingSource::Segments => {
                let key = crate::keys::parse_status_enqueue_time_index_key(key)
                    .filter(|p| !p.job_id.is_empty())?;
                Some(ListingRow {
                    inverted_enqueue_time: key.inverted_enqueue_time,
                    enqueue_time_ms: key.enqueue_time_ms(),
                    job_id: key.job_id,
                    segment: key.segment,
                    priority: key.priority,
                    next_attempt_starts_after_ms,
                })
            }
            ListingSource::MovedStart => {
                let key =
                    crate::keys::parse_moved_start_key(key).filter(|p| !p.job_id.is_empty())?;
                Some(ListingRow {
                    inverted_enqueue_time: key.inverted_enqueue_time,
                    enqueue_time_ms: key.enqueue_time_ms(),
                    job_id: key.job_id,
                    segment: ListingSegment::ScheduledFirst,
                    priority: key.priority,
                    next_attempt_starts_after_ms,
                })
            }
        }
    }
}

/// The ranges one `(segment, priority)` arm reads.
///
/// A first attempt's next attempt is normally at its enqueue time, so under
/// a clock split a `ScheduledFirst` arm on a shard whose moved-start list is
/// complete reads only the part of the segment whose enqueue times fall on
/// the split's side of `now_ms`, plus the moved-start entries enqueued on the
/// other side: for Waiting, the jobs enqueued at or before `now_ms` and the
/// listed jobs enqueued after it; for Scheduled, the reverse. A job whose two
/// times fall on opposite sides of `now_ms` has a moved-start entry (see
/// [`crate::keys::moved_start_listed`]), so the two ranges together hold every
/// row the split keeps, each once; the split still filters every row read.
/// Every other arm reads its whole range.
///
/// Membership is decided against the writer's clock, so this holds while
/// `now_ms` is not earlier than the clock that wrote a job's status. A reader
/// whose clock trails a writer's can miss, for the size of that lag, a job
/// whose next attempt falls inside it.
fn listing_arm_ranges(
    tenant: &str,
    segment: ListingSegment,
    priority: u8,
    split: ClockSplit,
    moved_start_list: bool,
    now_ms: i64,
) -> Vec<(ListingSource, KeyRange)> {
    use crate::keys;
    let arm = keys::idx_status_enqueue_time_priority_prefix(tenant, segment, priority);
    let arm_end = keys::end_bound(&arm);
    if segment != ListingSegment::ScheduledFirst || !moved_start_list {
        return vec![(ListingSource::Segments, (arm, arm_end))];
    }
    let arm_bound =
        keys::idx_status_enqueue_time_priority_time_bound(tenant, segment, priority, now_ms);
    let moved = keys::idx_moved_start_priority_prefix(tenant, priority);
    let moved_bound = keys::idx_moved_start_priority_time_bound(tenant, priority, now_ms);
    match split {
        ClockSplit::None => vec![(ListingSource::Segments, (arm, arm_end))],
        ClockSplit::Waiting => vec![
            (ListingSource::Segments, (arm_bound, arm_end)),
            (ListingSource::MovedStart, (moved, moved_bound)),
        ],
        ClockSplit::Future => {
            let moved_end = keys::end_bound(&moved);
            vec![
                (ListingSource::Segments, (arm, arm_bound)),
                (ListingSource::MovedStart, (moved_bound, moved_end)),
            ]
        }
    }
}

/// Rows a Waiting listing reads and drops before it asks for the due set
/// (see [`due_listing_rows`]). An arm's enqueue-time order says nothing about
/// a row whose next attempt is not at its enqueue time, so a tenant holding
/// many not-yet-due rows inside a Waiting range would otherwise have every
/// one of them read to find the few that are due.
const LISTING_DISCARD_BUDGET: usize = 8192;

/// The most due jobs [`due_listing_rows`] reads; a tenant with more keeps
/// walking its arms.
const DUE_SET_CAP: usize = 4096;

/// Every row a Waiting listing of `segments` (at `priority`, when pinned)
/// keeps at `now_ms`, in listing order (`enqueue_time_ms DESC, id ASC`), or
/// `None` when the tenant has more than [`DUE_SET_CAP`] due jobs.
///
/// The status/time index orders Scheduled jobs by next-attempt time, so its
/// range up to `now_ms` holds exactly the due jobs, however many not-yet-due
/// jobs share their enqueue-time range. Its keys carry neither enqueue time
/// nor priority, so each job's status record is read for them (and the job
/// record where a status was stored without them), and the rows are narrowed
/// and sorted here. A job that left the due set between the index read and
/// its status read is dropped.
async fn due_listing_rows(
    shard: &JobStoreShard,
    tenant: &str,
    segments: &[ListingSegment],
    priority: Option<u8>,
    now_ms: i64,
) -> DfResult<Option<Vec<ListingRow>>> {
    let (start, end) = status_index_range(tenant, QueryStatusFilter::Waiting, now_ms);
    let mut cursor = shard
        .open_range_cursor(start, end, &crate::scan_options())
        .await
        .map_err(exec_err)?;
    let mut ids: Vec<String> = Vec::new();
    while ids.len() <= DUE_SET_CAP {
        let chunk = cursor
            .next_kv_chunk(DUE_SET_CAP + 1 - ids.len())
            .await
            .map_err(exec_err)?;
        if chunk.is_empty() {
            break;
        }
        ids.extend(
            chunk
                .iter()
                .filter_map(|kv| crate::keys::parse_status_time_index_key(&kv.key))
                .map(|key| key.job_id)
                .filter(|job_id| !job_id.is_empty()),
        );
    }
    if ids.len() > DUE_SET_CAP {
        return Ok(None);
    }

    let record_point_lookups = |n: usize| {
        if let Some(metrics) = &shard.metrics {
            metrics.record_query_point_lookups(shard.name(), n as u64);
        }
    };
    record_point_lookups(ids.len());
    let statuses = shard
        .get_jobs_status_batch(tenant, &ids)
        .await
        .map_err(exec_err)?;
    let without_job_fields: Vec<String> = statuses
        .iter()
        .filter(|(_, status)| status.job_fields().is_none())
        .map(|(job_id, _)| job_id.clone())
        .collect();
    let jobs = if without_job_fields.is_empty() {
        HashMap::new()
    } else {
        record_point_lookups(without_job_fields.len());
        shard
            .get_jobs_batch(tenant, &without_job_fields)
            .await
            .map_err(exec_err)?
    };

    let mut rows: Vec<ListingRow> = Vec::with_capacity(statuses.len());
    for (job_id, status) in statuses {
        let segment = ListingSegment::from_status(&status);
        if status.kind != JobStatusKind::Scheduled
            || !segments.contains(&segment)
            || !scheduled_is_waiting(status.next_attempt_starts_after_ms, now_ms)
        {
            continue;
        }
        let job_fields = status.job_fields().or_else(|| {
            jobs.get(&job_id)
                .map(|job| (job.enqueue_time_ms(), job.priority()))
        });
        let Some((enqueue_time_ms, job_priority)) = job_fields else {
            continue;
        };
        if priority.is_some_and(|pinned| pinned != job_priority) {
            continue;
        }
        rows.push(ListingRow {
            inverted_enqueue_time: crate::keys::invert_enqueue_time(enqueue_time_ms),
            job_id,
            segment,
            priority: job_priority,
            enqueue_time_ms,
            next_attempt_starts_after_ms: status.next_attempt_starts_after_ms,
        });
    }
    rows.sort_unstable_by(|a, b| {
        (a.inverted_enqueue_time, &a.job_id).cmp(&(b.inverted_enqueue_time, &b.job_id))
    });
    Ok(Some(rows))
}

/// Rows the first chunk of an arm pulls; later chunks double up to the
/// batch size, so a small limit reads few keys per arm and a long listing
/// amortizes its cursor calls.
const LISTING_ARM_INITIAL_CHUNK: usize = 16;

/// One range of a `(segment, priority)` arm (see [`listing_arm_ranges`]),
/// pulled in growing chunks. Every key the cursor pulls counts toward the
/// scanned-keys metric.
struct ListingArm {
    source: ListingSource,
    cursor: crate::job_store_shard::scan::RangeScanCursor,
    buffer: VecDeque<ListingRow>,
    chunk: usize,
    exhausted: bool,
}

impl ListingArm {
    /// Pull the next chunk into the buffer, never more keys than `remaining`
    /// (the rows the limit still needs, at least one when called) or the
    /// batch size.
    async fn refill(&mut self, batch_size: usize, remaining: Option<usize>) -> DfResult<()> {
        if self.exhausted {
            return Ok(());
        }
        let want = self
            .chunk
            .min(batch_size)
            .min(remaining.unwrap_or(usize::MAX))
            .max(1);
        let chunk = self.cursor.next_kv_chunk(want).await.map_err(exec_err)?;
        if chunk.is_empty() {
            self.exhausted = true;
            return Ok(());
        }
        self.buffer.extend(
            chunk
                .iter()
                .filter_map(|kv| self.source.decode(&kv.key, &kv.value)),
        );
        self.chunk = (self.chunk * 2).min(batch_size.max(1));
        Ok(())
    }
}

/// Silo's priority domain; a pin outside it matches no job.
const PRIORITY_RANGE: std::ops::RangeInclusive<i64> = 0..=99;

/// The pinned priority as a key component, or `None` when the pin is
/// outside the domain and so selects no arm.
fn pinned_priority(value: i64) -> Option<u8> {
    PRIORITY_RANGE.contains(&value).then_some(value as u8)
}

/// The `(segment, priority)` arms a listing-index strategy walks: every
/// listed segment at the pinned priority, or, without a pin, every priority
/// present in each segment, found by a skip scan that reads one key per
/// distinct priority.
async fn resolve_listing_arms(
    shard: &JobStoreShard,
    tenant: &str,
    segments: &[ListingSegment],
    priority: Option<i64>,
) -> DfResult<Vec<(ListingSegment, u8)>> {
    use crate::keys;
    let mut arms = Vec::new();
    if let Some(priority) = priority {
        if let Some(priority) = pinned_priority(priority) {
            arms.extend(segments.iter().map(|segment| (*segment, priority)));
        }
        return Ok(arms);
    }
    for segment in segments {
        let segment_end = keys::end_bound(&keys::idx_status_enqueue_time_segment_prefix(
            tenant, *segment,
        ));
        let mut start = keys::idx_status_enqueue_time_segment_prefix(tenant, *segment);
        loop {
            if start >= segment_end {
                break;
            }
            let mut cursor = shard
                .open_range_cursor(start, segment_end.clone(), &crate::scan_options())
                .await
                .map_err(exec_err)?;
            let chunk = cursor.next_kv_chunk(1).await.map_err(exec_err)?;
            let Some(kv) = chunk.first() else {
                break;
            };
            // A key in the segment range that does not parse is stepped over,
            // as the arm walk skips it.
            let Some(found) = keys::parse_status_enqueue_time_index_key(&kv.key) else {
                start = keys::end_bound(&kv.key);
                continue;
            };
            arms.push((*segment, found.priority));
            start = keys::end_bound(&keys::idx_status_enqueue_time_priority_prefix(
                tenant,
                *segment,
                found.priority,
            ));
        }
    }
    Ok(arms)
}

/// Streams a tenant's status-segmented enqueue-time index key-only: one arm
/// per `(segment, priority)`, merged on `(inverted enqueue time, id)` so the
/// output is `enqueue_time_ms DESC, id ASC` across arms, with the pins and
/// the clock split applied from the keys and values against one `now`
/// snapshot that also labels `status_kind`. No arm pulls more keys than the
/// limit still needs, and dropping the stream drops every cursor.
fn status_enqueue_time_index_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let JobsScanStrategy::ListingIndex { tenant, segments, priority, split, .. } = strategy else {
            return; // guarded by the resolver; nothing to emit otherwise
        };
        let shard_id = shard.name().to_string();
        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();
        let batch_size = batch_size.max(1);
        // The pin as a key component; a pin outside the domain opens no arm,
        // so its listing never reads a row.
        let pinned = priority.and_then(pinned_priority);

        let arm_keys = resolve_listing_arms(&shard, &tenant, &segments, priority).await?;
        if let Some(metrics) = &shard.metrics {
            metrics.record_query_listing_index_arms(shard.name(), arm_keys.len() as u64);
        }
        let moved_start_list = shard.moved_start_list_complete();
        let mut arms: Vec<ListingArm> = Vec::with_capacity(arm_keys.len());
        for (segment, priority) in arm_keys {
            for (source, (start, end)) in
                listing_arm_ranges(&tenant, segment, priority, split, moved_start_list, now_ms)
            {
                let cursor = shard
                    .open_range_cursor(start, end, &crate::scan_options())
                    .await
                    .map_err(exec_err)?;
                arms.push(ListingArm {
                    source,
                    cursor,
                    buffer: VecDeque::new(),
                    chunk: LISTING_ARM_INITIAL_CHUNK,
                    exhausted: false,
                });
            }
        }

        let mut sent = 0usize;
        let remaining = |sent: usize, pending: usize| limit.map(|l| l.saturating_sub(sent + pending));
        for arm in arms.iter_mut() {
            arm.refill(batch_size, remaining(sent, 0)).await?;
        }
        let mut out: Vec<ListingRow> = Vec::with_capacity(batch_size);
        // Rows the split dropped, and the listing position of the last row
        // sent, which every row still to come sorts after.
        let mut discarded = 0usize;
        let mut last_sent: Option<(u64, String)> = None;
        let mut due_set_asked = false;
        loop {
            if limit.is_some_and(|l| sent + out.len() >= l) {
                break;
            }
            // The arm whose head sorts first; heads are the smallest row of
            // each arm, and no job is in two arms.
            let next = arms
                .iter()
                .enumerate()
                .filter_map(|(i, arm)| arm.buffer.front().map(|row| ((row.inverted_enqueue_time, row.job_id.as_str()), i)))
                .min()
                .map(|(_, i)| i);
            let Some(i) = next else {
                break;
            };
            let Some(row) = arms[i].buffer.pop_front() else {
                break;
            };
            if split.keeps(row.segment, row.next_attempt_starts_after_ms, now_ms) {
                out.push(row);
            } else {
                discarded += 1;
            }
            // A Waiting listing that keeps dropping rows is walking jobs that
            // are not due. The due set, when small enough to read, holds
            // every row the arms have yet to yield: the rest of the listing
            // is its rows past the last row kept.
            if split == ClockSplit::Waiting && !due_set_asked && discarded >= LISTING_DISCARD_BUDGET {
                due_set_asked = true;
                if let Some(due) = due_listing_rows(&shard, &tenant, &segments, pinned, now_ms).await? {
                    let last_kept = out
                        .last()
                        .map(|row| (row.inverted_enqueue_time, row.job_id.clone()))
                        .or(last_sent.take());
                    let rest = due.into_iter().filter(|row| {
                        last_kept.as_ref().is_none_or(|(inverted, job_id)| {
                            (row.inverted_enqueue_time, row.job_id.as_str()) > (*inverted, job_id.as_str())
                        })
                    });
                    for row in rest {
                        if limit.is_some_and(|l| sent + out.len() >= l) {
                            break;
                        }
                        out.push(row);
                        if out.len() >= batch_size {
                            let batch = build_listing_index_batch(&projection, &shard_id, &tenant, &out, now_ms)?;
                            sent += batch.num_rows();
                            out.clear();
                            yield batch;
                        }
                    }
                    break;
                }
            }
            // Refill the emptied arm only while the limit is unmet, so the
            // last key a listing reads is the one that meets its limit. A
            // Waiting listing that may still turn to the due set reads no
            // further ahead than the rows left in its discard budget.
            if arms[i].buffer.is_empty() && limit.is_none_or(|l| sent + out.len() < l) {
                let mut want = remaining(sent, out.len());
                if split == ClockSplit::Waiting && !due_set_asked {
                    let budget_left = LISTING_DISCARD_BUDGET.saturating_sub(discarded).max(1);
                    want = Some(want.map_or(budget_left, |w| w.min(budget_left)));
                }
                arms[i].refill(batch_size, want).await?;
            }
            if out.len() >= batch_size {
                let batch = build_listing_index_batch(&projection, &shard_id, &tenant, &out, now_ms)?;
                sent += batch.num_rows();
                if split == ClockSplit::Waiting && !due_set_asked {
                    last_sent = out
                        .last()
                        .map(|row| (row.inverted_enqueue_time, row.job_id.clone()));
                }
                out.clear();
                yield batch;
            }
        }
        if !out.is_empty() {
            let batch = build_listing_index_batch(&projection, &shard_id, &tenant, &out, now_ms)?;
            yield batch;
        }
    }
}

/// The `status_kind` label of a listing-index row: the segment's kind, with
/// the two Scheduled segments split into Waiting and Scheduled by the entry's
/// next-attempt time against the query's snapshot.
fn listing_row_status_label(row: &ListingRow, now_ms: i64) -> &'static str {
    match row.segment {
        ListingSegment::ScheduledFirst | ListingSegment::ScheduledRetry => {
            if scheduled_is_waiting(row.next_attempt_starts_after_ms, now_ms) {
                "Waiting"
            } else {
                "Scheduled"
            }
        }
        ListingSegment::Running => "Running",
        ListingSegment::Succeeded => "Succeeded",
        ListingSegment::Failed => "Failed",
        ListingSegment::Cancelled => "Cancelled",
    }
}

fn build_listing_index_batch(
    projection: &SchemaRef,
    shard_id: &str,
    tenant: &str,
    rows: &[ListingRow],
    now_ms: i64,
) -> DfResult<RecordBatch> {
    let n = rows.len();
    if projection.fields().is_empty() {
        return make_empty_projection_batch(projection, n);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.fields().len());
    for f in projection.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "shard_id" => Arc::new(StringArray::from(vec![shard_id; n])),
            "tenant" => Arc::new(StringArray::from(vec![tenant; n])),
            "id" => Arc::new(StringArray::from(
                rows.iter().map(|r| r.job_id.as_str()).collect::<Vec<_>>(),
            )),
            "enqueue_time_ms" => Arc::new(Int64Array::from(
                rows.iter().map(|r| r.enqueue_time_ms).collect::<Vec<_>>(),
            )),
            "status_kind" => Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| Some(listing_row_status_label(r, now_ms)))
                    .collect::<Vec<_>>(),
            )),
            "priority" => Arc::new(UInt8Array::from(
                rows.iter().map(|r| r.priority).collect::<Vec<_>>(),
            )),
            _ => new_null_array(f.data_type(), n),
        };
        cols.push(col);
    }
    RecordBatch::try_new(Arc::clone(projection), cols)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// What a tenant-scoped count sums from the per-status counters.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CounterTally {
    /// Every status counter: the tenant's live job total.
    All,
    /// The counters of these stored kinds.
    Kinds(Vec<JobStatusKind>),
}

/// The counters a strategy's row tally can be read from, or `None` when it
/// cannot: the strategy must be tenant-scoped, carry no pin, and its status
/// list must name only stored kinds or hold both Waiting and Scheduled
/// (which together are the stored Scheduled kind). A list with only one of
/// the virtual statuses splits a counter by time, which no counter answers.
fn counter_tally(strategy: &JobsScanStrategy) -> Option<CounterTally> {
    let statuses: &[QueryStatusFilter] = match strategy {
        JobsScanStrategy::FullScan { tenant: Some(_) } => return Some(CounterTally::All),
        JobsScanStrategy::Status {
            tenant: Some(_),
            status,
        } => std::slice::from_ref(status),
        JobsScanStrategy::StatusUnion { statuses, .. } => statuses,
        JobsScanStrategy::ListingIndex {
            statuses,
            priority: None,
            attempt: None,
            ..
        } if !statuses.is_empty() => statuses,
        _ => return None,
    };
    let has_waiting = statuses.contains(&QueryStatusFilter::Waiting);
    let has_future = statuses.contains(&QueryStatusFilter::FutureScheduled);
    if has_waiting != has_future {
        return None;
    }
    let mut kinds: Vec<JobStatusKind> = Vec::new();
    for status in statuses {
        let kind = match status {
            QueryStatusFilter::Stored(kind) => *kind,
            QueryStatusFilter::Waiting | QueryStatusFilter::FutureScheduled => {
                JobStatusKind::Scheduled
            }
        };
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    Some(CounterTally::Kinds(kinds))
}

/// COUNT(*) fast path: sum the transactionally-maintained per-status
/// counters instead of walking an index. Emits a single zero-column batch
/// whose row count is the tenant's live job total, or its total across the
/// stored kinds the status predicate names.
fn count_from_counters_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    strategy: JobsScanStrategy,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let (Some(tenant), Some(tally)) = (strategy_tenant(&strategy), counter_tally(&strategy)) else {
            return; // guarded by the resolver; nothing to emit otherwise
        };
        let total = match tally {
            CounterTally::All => shard.count_tenant_live_jobs(tenant).await,
            CounterTally::Kinds(kinds) => shard.count_tenant_jobs_in_kinds(tenant, &kinds).await,
        }
        .map_err(exec_err)?;
        yield make_empty_projection_batch(&projection, total.max(0) as usize)?;
    }
}

/// Streams the status/time index in bounded chunks, emitting RecordBatches with
/// no point-lookups. Used when the projection only needs tenant, id,
/// status_kind, or status_changed_at_ms (including the COUNT(*) fallback when
/// counter-based counting is disabled). Serves FullScan (one whole-prefix range)
/// and StatusUnion (one range per status arm, all planned from a single clock
/// snapshot that also fixes the emitted virtual-status labels).
fn status_index_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        // FullScan keeps its per-batch label clock (`None`); a union plans every
        // arm's range from one snapshot and labels rows with that same snapshot,
        // so a job crossing its scheduled-start time mid-scan cannot appear in
        // two arms or carry a label inconsistent with the arm that produced it.
        let (ranges, label_now): (Vec<KeyRange>, Option<i64>) = match &strategy {
            JobsScanStrategy::StatusUnion { tenant, statuses } => {
                let scan_now = crate::job_store_shard::helpers::now_epoch_ms();
                (
                    statuses
                        .iter()
                        .map(|status| status_index_range(tenant, *status, scan_now))
                        .collect(),
                    Some(scan_now),
                )
            }
            JobsScanStrategy::FullScan { tenant: Some(t) } => {
                let start = crate::keys::idx_status_time_tenant_prefix(t);
                let end = crate::keys::end_bound(&start);
                (vec![(start, end)], None)
            }
            _ => {
                let start = crate::keys::idx_status_time_all_prefix();
                let end = crate::keys::end_bound(&start);
                (vec![(start, end)], None)
            }
        };
        let shard_id = shard.name().to_string();
        let mut sent = 0usize;
        'ranges: for (start, end) in ranges {
            let mut cursor = shard
                .open_range_cursor(start, end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            loop {
                // Scan-limit short-circuit counts rows already emitted by prior arms.
                if limit.is_some_and(|l| sent >= l) {
                    break 'ranges;
                }
                // Never pull more index keys than the LIMIT still needs.
                let want = limit.map_or(batch_size, |l| batch_size.min(l - sent));
                let chunk = cursor.next_kv_chunk(want).await.map_err(exec_err)?;
                if chunk.is_empty() {
                    break;
                }
                let mut rows: Vec<(String, String, String, i64)> = Vec::with_capacity(chunk.len());
                for kv in &chunk {
                    let Some(p) = crate::keys::parse_status_time_index_key(&kv.key)
                        .filter(|p| !p.job_id.is_empty())
                    else {
                        continue;
                    };
                    let changed = p.changed_at_ms();
                    rows.push((p.tenant, p.job_id, p.status, changed));
                }
                if rows.is_empty() {
                    continue;
                }
                if let Some(l) = limit {
                    let remaining = l - sent;
                    if rows.len() > remaining {
                        rows.truncate(remaining);
                    }
                }
                let batch_now =
                    label_now.unwrap_or_else(crate::job_store_shard::helpers::now_epoch_ms);
                let batch = build_status_index_batch(&projection, &shard_id, &rows, batch_now)?;
                sent += batch.num_rows();
                yield batch;
            }
        }
    }
}

/// Tenant-scoped status/time index range for one status filter arm. `now_ms`
/// fixes the virtual Waiting / FutureScheduled boundary within the stored
/// Scheduled range, so all arms of a union planned from the same snapshot
/// partition the index without overlap.
fn status_index_range(tenant: &str, status: QueryStatusFilter, now_ms: i64) -> KeyRange {
    use crate::keys;
    let inverted_now = u64::MAX - (now_ms.max(0) as u64);
    match status {
        QueryStatusFilter::Stored(kind) => {
            let start = keys::idx_status_time_prefix(tenant, kind.as_str());
            let end = keys::end_bound(&start);
            (start, end)
        }
        QueryStatusFilter::Waiting => {
            let start = keys::idx_status_time_prefix_with_time(tenant, "Scheduled", inverted_now);
            let end = keys::end_bound(&keys::idx_status_time_prefix(tenant, "Scheduled"));
            (start, end)
        }
        QueryStatusFilter::FutureScheduled => {
            let start = keys::idx_status_time_prefix(tenant, "Scheduled");
            let end = keys::idx_status_time_prefix_with_time(tenant, "Scheduled", inverted_now);
            (start, end)
        }
    }
}

/// Build a RecordBatch for the status-index fast path from a chunk of index entries.
/// `now_ms` is the clock used for the virtual Waiting/Scheduled label split.
fn build_status_index_batch(
    projection: &SchemaRef,
    shard_id: &str,
    chunk: &[(String, String, String, i64)],
    now_ms: i64,
) -> DfResult<RecordBatch> {
    let n = chunk.len();
    if projection.fields().is_empty() {
        return make_empty_projection_batch(projection, n);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.fields().len());
    for f in projection.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "shard_id" => Arc::new(StringArray::from(vec![shard_id; n])),
            "tenant" => Arc::new(StringArray::from(
                chunk
                    .iter()
                    .map(|(t, _, _, _)| t.as_str())
                    .collect::<Vec<_>>(),
            )),
            "id" => Arc::new(StringArray::from(
                chunk
                    .iter()
                    .map(|(_, id, _, _)| id.as_str())
                    .collect::<Vec<_>>(),
            )),
            "status_kind" => {
                // Apply the same Waiting/Scheduled logic as display_status_kind.
                // For Scheduled jobs, the index timestamp is next_attempt_starts_after_ms
                // (see status_index_timestamp). If that time has passed, the job is Waiting.
                Arc::new(StringArray::from(
                    chunk
                        .iter()
                        .map(|(_, _, sk, ts)| {
                            if sk == "Scheduled" && *ts <= now_ms {
                                Some("Waiting")
                            } else {
                                Some(sk.as_str())
                            }
                        })
                        .collect::<Vec<_>>(),
                ))
            }
            "status_changed_at_ms" => Arc::new(Int64Array::from(
                chunk
                    .iter()
                    .map(|(_, _, _, ts)| Some(*ts))
                    .collect::<Vec<_>>(),
            )),
            _ => new_null_array(f.data_type(), n),
        };
        cols.push(col);
    }
    RecordBatch::try_new(Arc::clone(projection), cols)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// FullScan + need_job_info path: streams `job_info` in bounded windows, joining
/// each window against `job_status` via a lock-step merge (both keyspaces are
/// ordered by `(tenant, job_id)`). Reads each KV exactly once and holds only one
/// window in memory, so a full-tenant scan stays O(batch) instead of buffering
/// every `JobView` — this is the path the editor's `ORDER BY enqueue_time_ms`
/// query lands on, and the one that used to OOM the node.
fn fullscan_join_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    needs: ProjectionNeeds,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    async_stream::try_stream! {
        let JobsScanStrategy::FullScan { tenant } = strategy else {
            return; // guarded by the caller
        };
        let shard_id = shard.name().to_string();
        // One clock snapshot per query labels every window's `status_kind`.
        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();

        let (info_start, info_end) = match &tenant {
            Some(t) => {
                let s = crate::keys::job_info_prefix(t);
                let e = crate::keys::end_bound(&s);
                (s, e)
            }
            None => {
                let s = crate::keys::jobs_prefix();
                let e = crate::keys::end_bound(&s);
                (s, e)
            }
        };
        let mut info_cursor = shard
            .open_range_cursor(info_start, info_end, &crate::scan_options())
            .await
            .map_err(exec_err)?;

        // Only open the status join cursor when a status column is projected.
        let mut status_join = if needs.need_any_status() {
            let (status_start, status_end) = match &tenant {
                Some(t) => {
                    let s = crate::keys::job_status_prefix(t);
                    let e = crate::keys::end_bound(&s);
                    (s, e)
                }
                None => {
                    let s = crate::keys::jobs_status_prefix();
                    let e = crate::keys::end_bound(&s);
                    (s, e)
                }
            };
            let cursor = shard
                .open_range_cursor(status_start, status_end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            Some(StatusJoinCursor::new(cursor, batch_size))
        } else {
            None
        };

        let mut sent = 0usize;
        loop {
            if limit.is_some_and(|l| sent >= l) {
                break;
            }
            // Never pull more job_info keys than the LIMIT still needs.
            let want = limit.map_or(batch_size, |l| batch_size.min(l - sent));
            let info_chunk = info_cursor.next_kv_chunk(want).await.map_err(exec_err)?;
            if info_chunk.is_empty() {
                break;
            }
            // Decode the window's job_info values (range scans skip tombstones,
            // so every entry is a live job).
            let mut infos: Vec<(String, String, JobView)> = Vec::with_capacity(info_chunk.len());
            for kv in info_chunk {
                let Some(p) =
                    crate::keys::parse_job_info_key(&kv.key).filter(|p| !p.job_id.is_empty())
                else {
                    continue;
                };
                infos.push((p.tenant, p.job_id, JobView::new(kv.value).map_err(exec_err)?));
            }
            if infos.is_empty() {
                continue;
            }
            if let Some(l) = limit {
                let remaining = l - sent;
                if infos.len() > remaining {
                    infos.truncate(remaining);
                }
            }

            // Advance the status cursor up to this window's last key.
            let mut status_map: HashMap<(String, String), JobStatus> = HashMap::new();
            if let Some(join) = status_join.as_mut() {
                let last = infos.last().expect("infos non-empty");
                let window_end = (last.0.clone(), last.1.clone());
                join.collect_window(&window_end, &mut status_map).await?;
            }

            let pairs: Vec<(String, String)> =
                infos.iter().map(|(t, id, _)| (t.clone(), id.clone())).collect();
            let jobs_map: HashMap<(String, String), JobView> = infos
                .into_iter()
                .map(|(t, id, view)| ((t, id), view))
                .collect();
            let pair_refs: Vec<&(String, String)> = pairs.iter().collect();
            let batch = build_job_pairs_batch(
                &projection,
                &shard_id,
                &pair_refs,
                &jobs_map,
                &status_map,
                now_ms,
            )?;
            sent += batch.num_rows();
            yield batch;
        }
    }
}

/// A `job_status` range cursor that a merge-join drives forward one window at a
/// time. Buffers at most one pulled chunk of not-yet-consumed status rows, so a
/// full scan stays O(batch) even though `job_info` and `job_status` are walked
/// as two independent iterators.
struct StatusJoinCursor {
    cursor: crate::job_store_shard::scan::RangeScanCursor,
    buffer: VecDeque<KeyValue>,
    exhausted: bool,
    batch_size: usize,
}

impl StatusJoinCursor {
    fn new(cursor: crate::job_store_shard::scan::RangeScanCursor, batch_size: usize) -> Self {
        Self {
            cursor,
            buffer: VecDeque::new(),
            exhausted: false,
            batch_size,
        }
    }

    /// Insert into `out` (keyed by `(tenant, job_id)`) every status record whose
    /// key is `<= window_end`. Status rows past the window are left buffered for
    /// the next call. Both keyspaces encode `(tenant, job_id)` with the same
    /// order-preserving tuple encoding, so Rust tuple comparison matches on-disk
    /// key order.
    async fn collect_window(
        &mut self,
        window_end: &(String, String),
        out: &mut HashMap<(String, String), JobStatus>,
    ) -> DfResult<()> {
        loop {
            if self.buffer.is_empty() {
                if self.exhausted {
                    break;
                }
                let chunk = self
                    .cursor
                    .next_kv_chunk(self.batch_size)
                    .await
                    .map_err(exec_err)?;
                if chunk.is_empty() {
                    self.exhausted = true;
                    break;
                }
                self.buffer.extend(chunk);
            }
            let front_key = {
                let kv = self.buffer.front().expect("buffer non-empty");
                crate::keys::parse_job_status_key(&kv.key)
                    .filter(|p| !p.job_id.is_empty())
                    .map(|p| (p.tenant, p.job_id))
            };
            match front_key {
                None => {
                    // Malformed/empty key — drop and continue.
                    self.buffer.pop_front();
                }
                Some(key) if key <= *window_end => {
                    let kv = self.buffer.pop_front().expect("buffer non-empty");
                    let status =
                        crate::job_store_shard::helpers::decode_job_status_owned(&kv.value)
                            .map_err(exec_err)?;
                    out.insert(key, status);
                }
                Some(_) => break, // front is past this window; keep it buffered
            }
        }
        Ok(())
    }
}

/// Non-FullScan path: resolves `(tenant, job_id)` pairs from an index in bounded
/// chunks and hydrates each chunk with `fetch_batch_data`, yielding a batch per
/// chunk. Covers ExactId, Metadata, and Status strategies.
fn job_pairs_stream(
    shard: Arc<JobStoreShard>,
    projection: SchemaRef,
    needs: ProjectionNeeds,
    strategy: JobsScanStrategy,
    batch_size: usize,
    limit: Option<usize>,
) -> impl Stream<Item = DfResult<RecordBatch>> {
    // Cap hydration batches so DataFusion can stop early for LIMIT queries; full
    // scans pay near-identical total I/O (same ops, more smaller batches).
    const POINT_LOOKUP_BATCH: usize = 256;
    async_stream::try_stream! {
        let shard_id = shard.name().to_string();
        let fetch_batch = batch_size.clamp(1, POINT_LOOKUP_BATCH);

        // One clock snapshot per query: it plans every range, decides the
        // clock split, and labels `status_kind`, so a job crossing its
        // scheduled-start time mid-scan cannot fall into two arms' ranges or
        // carry a label inconsistent with the arm that produced it.
        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();

        // ExactId with a tenant: synthesize the single pair, no scan required.
        if let JobsScanStrategy::ExactId { tenant: Some(tenant), id } = &strategy {
            let pairs = vec![(tenant.clone(), id.clone())];
            let (jobs_map, status_map) = fetch_batch_data(&shard, &pairs, &needs).await?;
            let existing: Vec<&(String, String)> = if needs.need_job_info || needs.needs_existence_check {
                pairs.iter().filter(|pair| jobs_map.contains_key(*pair)).collect()
            } else {
                pairs.iter().collect()
            };
            if !existing.is_empty() {
                yield build_job_pairs_batch(&projection, &shard_id, &existing, &jobs_map, &status_map, now_ms)?;
            }
            return;
        }

        // A listing-index strategy hydrating job-record columns: walk one
        // range per listed segment (per segment and priority when pinned),
        // applying the pins and the clock split from the keys and values. No
        // ordering is declared, so there is no merge, and priorities are
        // found only for a `ScheduledFirst` segment read from one side of the
        // clock (see `listing_arm_ranges`), whose ranges are per priority.
        if let JobsScanStrategy::ListingIndex { tenant, segments, priority, split, .. } = &strategy {
            let pinned = match priority {
                Some(p) => match pinned_priority(*p) {
                    Some(p) => Some(p),
                    None => return,
                },
                None => None,
            };
            let moved_start_list = shard.moved_start_list_complete() && *split != ClockSplit::None;
            let mut ranges: Vec<(ListingSource, KeyRange)> = Vec::new();
            for segment in segments {
                if moved_start_list && *segment == ListingSegment::ScheduledFirst {
                    for (_, p) in resolve_listing_arms(&shard, tenant, &[*segment], *priority).await? {
                        ranges.extend(listing_arm_ranges(tenant, *segment, p, *split, true, now_ms));
                    }
                    continue;
                }
                let start = match pinned {
                    Some(p) => crate::keys::idx_status_enqueue_time_priority_prefix(tenant, *segment, p),
                    None => crate::keys::idx_status_enqueue_time_segment_prefix(tenant, *segment),
                };
                let end = crate::keys::end_bound(&start);
                ranges.push((ListingSource::Segments, (start, end)));
            }
            let mut sent = 0usize;
            // A Waiting listing that keeps dropping rows turns to the due set
            // (see `due_listing_rows`), which holds every row its ranges have
            // yet to yield. The ranges are not merged, so the rows already
            // sent are told apart by id, remembered while there are few
            // enough for the due set to be readable at all.
            let mut discarded = 0usize;
            let mut sent_ids: Option<HashSet<String>> =
                (*split == ClockSplit::Waiting).then(HashSet::new);
            let mut due: Option<Vec<ListingRow>> = None;
            'ranges: for (source, (start, end)) in ranges {
                let mut cursor = shard
                    .open_range_cursor(start, end, &crate::scan_options())
                    .await
                    .map_err(exec_err)?;
                let mut pending: Vec<(String, String)> = Vec::new();
                let mut done = false;
                loop {
                    if limit.is_some_and(|l| sent >= l) {
                        break 'ranges;
                    }
                    let want = limit.map_or(fetch_batch, |l| fetch_batch.min(l - sent));
                    while pending.len() < want && !done {
                        let chunk = cursor
                            .next_kv_chunk(want - pending.len())
                            .await
                            .map_err(exec_err)?;
                        if chunk.is_empty() {
                            done = true;
                            break;
                        }
                        for kv in &chunk {
                            let Some(row) = source.decode(&kv.key, &kv.value) else {
                                continue;
                            };
                            if split.keeps(row.segment, row.next_attempt_starts_after_ms, now_ms) {
                                pending.push((tenant.clone(), row.job_id));
                            } else {
                                discarded += 1;
                            }
                        }
                        if sent_ids.is_some() && discarded >= LISTING_DISCARD_BUDGET {
                            due = due_listing_rows(&shard, tenant, segments, pinned, now_ms).await?;
                            if due.is_some() {
                                break 'ranges;
                            }
                            sent_ids = None;
                        }
                    }
                    if pending.is_empty() {
                        break;
                    }
                    if let Some(l) = limit {
                        pending.truncate(l - sent);
                    }
                    let (jobs_map, status_map) = fetch_batch_data(&shard, &pending, &needs).await?;
                    let existing: Vec<&(String, String)> = if needs.need_job_info || needs.needs_existence_check {
                        pending.iter().filter(|pair| jobs_map.contains_key(*pair)).collect()
                    } else {
                        pending.iter().collect()
                    };
                    if !existing.is_empty() {
                        let batch =
                            build_job_pairs_batch(&projection, &shard_id, &existing, &jobs_map, &status_map, now_ms)?;
                        sent += batch.num_rows();
                        if let Some(ids) = sent_ids.as_mut() {
                            ids.extend(existing.iter().map(|(_, job_id)| job_id.clone()));
                        }
                        if sent_ids.as_ref().is_some_and(|ids| ids.len() > DUE_SET_CAP) {
                            sent_ids = None;
                        }
                        yield batch;
                    }
                    pending.clear();
                    if done {
                        break;
                    }
                }
            }
            if let Some(due) = due {
                let sent_ids = sent_ids.unwrap_or_default();
                let rest: Vec<(String, String)> = due
                    .into_iter()
                    .filter(|row| !sent_ids.contains(&row.job_id))
                    .map(|row| (tenant.clone(), row.job_id))
                    .collect();
                for chunk in rest.chunks(fetch_batch) {
                    if limit.is_some_and(|l| sent >= l) {
                        break;
                    }
                    let chunk = &chunk[..limit.map_or(chunk.len(), |l| chunk.len().min(l - sent))];
                    let (jobs_map, status_map) = fetch_batch_data(&shard, chunk, &needs).await?;
                    let existing: Vec<&(String, String)> = if needs.need_job_info || needs.needs_existence_check {
                        chunk.iter().filter(|pair| jobs_map.contains_key(*pair)).collect()
                    } else {
                        chunk.iter().collect()
                    };
                    if !existing.is_empty() {
                        let batch =
                            build_job_pairs_batch(&projection, &shard_id, &existing, &jobs_map, &status_map, now_ms)?;
                        sent += batch.num_rows();
                        yield batch;
                    }
                }
            }
            return;
        }

        // All plans (one per union arm; a single plan otherwise) are computed from
        // the snapshot.
        let plans = pairs_scan_plans(&strategy, now_ms)?;

        let mut sent = 0usize;
        'plans: for (start, end, extractor) in plans {
            let mut cursor = shard
                .open_range_cursor(start, end, &crate::scan_options())
                .await
                .map_err(exec_err)?;

            let mut pending: Vec<(String, String)> = Vec::new();
            let mut done = false;
            loop {
                // Scan-limit short-circuit counts rows already emitted by prior arms.
                if limit.is_some_and(|l| sent >= l) {
                    break 'plans;
                }
                // Fill `pending` up to a hydration batch, but never resolve more pairs
                // than the LIMIT still needs (so a small LIMIT scans few index keys).
                let want = limit.map_or(fetch_batch, |l| fetch_batch.min(l - sent));
                while pending.len() < want && !done {
                    let chunk = cursor
                        .next_kv_chunk(want - pending.len())
                        .await
                        .map_err(exec_err)?;
                    if chunk.is_empty() {
                        done = true;
                        break;
                    }
                    for kv in &chunk {
                        match extractor(&kv.key) {
                            ControlFlow::Continue(Some(pair)) => pending.push(pair),
                            ControlFlow::Continue(None) => {}
                            ControlFlow::Break(()) => {
                                done = true;
                                break;
                            }
                        }
                    }
                }
                if pending.is_empty() {
                    break;
                }
                if let Some(l) = limit {
                    let remaining = l - sent;
                    if pending.len() > remaining {
                        pending.truncate(remaining);
                    }
                }
                let (jobs_map, status_map) = fetch_batch_data(&shard, &pending, &needs).await?;
                // With job_info fetched, the map is the authoritative presence check;
                // otherwise the index scan is the source of truth (scans skip tombstones).
                let existing: Vec<&(String, String)> = if needs.need_job_info || needs.needs_existence_check {
                    pending.iter().filter(|pair| jobs_map.contains_key(*pair)).collect()
                } else {
                    pending.iter().collect()
                };
                if !existing.is_empty() {
                    let batch =
                        build_job_pairs_batch(&projection, &shard_id, &existing, &jobs_map, &status_map, now_ms)?;
                    sent += batch.num_rows();
                    yield batch;
                }
                pending.clear();
                if done {
                    break;
                }
            }
        }
    }
}

/// Compute the `(start, end, extractor)` scan plans for a non-FullScan pair
/// resolution — one plan per union arm for StatusUnion, a single plan for every
/// other strategy. The extractor mirrors the `ControlFlow` contract of the
/// collect-oriented `scan_*` helpers so early-exit and skip semantics are preserved.
fn pairs_scan_plans(strategy: &JobsScanStrategy, now_ms: i64) -> DfResult<Vec<PairsScanPlan>> {
    if let JobsScanStrategy::StatusUnion { tenant, statuses } = strategy {
        // Per-status byte ranges are disjoint against the shared `now_ms`
        // snapshot (a job has exactly one stored status; the virtual
        // Waiting/FutureScheduled split partitions by time), so no cross-range
        // dedup is performed. Each arm still opens its own cursor at its own DB
        // snapshot, so a job transitioning between two union statuses mid-scan
        // can straddle arms — the same tolerance today's index streams have for
        // mid-scan transitions.
        return Ok(statuses
            .iter()
            .map(|status| status_pairs_scan_plan(Some(tenant), *status, now_ms))
            .collect());
    }
    Ok(vec![single_pairs_scan_plan(strategy, now_ms)?])
}

/// One key range to walk and the extractor that turns its keys into pairs.
type PairsScanPlan = (Vec<u8>, Vec<u8>, PairExtractor);

/// Single-range scan plan for every non-union strategy.
fn single_pairs_scan_plan(strategy: &JobsScanStrategy, now_ms: i64) -> DfResult<PairsScanPlan> {
    use crate::keys;
    Ok(match strategy {
        JobsScanStrategy::ExactId { tenant: None, id } => {
            let start = keys::jobs_prefix();
            let end = keys::end_bound(&start);
            let id = id.clone();
            let f: PairExtractor = Box::new(move |key: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_job_info_key(key)
                        .filter(|p| !p.job_id.is_empty() && p.job_id == id)
                        .map(|p| (p.tenant, p.job_id)),
                )
            });
            (start, end, f)
        }
        JobsScanStrategy::MetadataExact {
            tenant: Some(t),
            key,
            value,
            id_lower,
        } => {
            let prefix = keys::idx_metadata_prefix(t, key, value);
            let end = keys::end_bound(&prefix);
            // Entries of one value sort by job id, and the key encoding
            // preserves string order, so the bound's own key is where the
            // entries with `id >= bound` begin. An exclusive bound skips the
            // one entry equal to it.
            let start = match id_lower {
                Some(bound) => keys::idx_metadata_key(t, key, value, &bound.id),
                None => prefix,
            };
            let skip = id_lower
                .as_ref()
                .filter(|bound| !bound.inclusive)
                .map(|bound| bound.id.clone());
            let tenant = t.clone();
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_metadata_index_key(k)
                        .filter(|p| {
                            !p.job_id.is_empty() && skip.as_deref() != Some(p.job_id.as_str())
                        })
                        .map(|p| (tenant.clone(), p.job_id)),
                )
            });
            (start, end, f)
        }
        JobsScanStrategy::MetadataPrefix {
            tenant: Some(t),
            key,
            prefix,
        } => {
            let start = keys::idx_metadata_prefix(t, key, prefix);
            let end = keys::end_bound(&keys::idx_metadata_key_only_prefix(t, key));
            let tenant = t.clone();
            let prefix = prefix.clone();
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                let Some(parsed) = keys::parse_metadata_index_key(k) else {
                    return ControlFlow::Continue(None);
                };
                if parsed.value.starts_with(&prefix) && !parsed.job_id.is_empty() {
                    ControlFlow::Continue(Some((tenant.clone(), parsed.job_id)))
                } else if parsed.value.as_str() > prefix.as_str()
                    && !parsed.value.starts_with(&prefix)
                {
                    // Values sort lexicographically; once past the prefix range, stop.
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(None)
                }
            });
            (start, end, f)
        }
        JobsScanStrategy::Status { tenant, status } => {
            status_pairs_scan_plan(tenant.as_deref(), *status, now_ms)
        }
        // No-tenant metadata filters have no tenant-scoped index, so scan all
        // job_info and let DataFusion's FilterExec re-apply the (Inexact) filter.
        // ExactId{Some} is handled by the caller; FullScan by other stream paths.
        JobsScanStrategy::MetadataExact { tenant: None, .. }
        | JobsScanStrategy::MetadataPrefix { tenant: None, .. }
        | JobsScanStrategy::ExactId {
            tenant: Some(_), ..
        }
        | JobsScanStrategy::FullScan { .. } => all_jobs_pairs_plan(),
        // Unions are expanded into per-arm plans by `pairs_scan_plans` before this
        // function is reached, and the listing-index strategy walks its own
        // ranges in `job_pairs_stream` before any plan is computed. Falling
        // through to the all-jobs plan would silently scan every tenant while
        // the predicate is classified Exact, so both fail instead.
        JobsScanStrategy::StatusUnion { .. } | JobsScanStrategy::ListingIndex { .. } => {
            return Err(DataFusionError::Internal(format!(
                "{strategy} has no single pairs scan plan"
            )));
        }
    })
}

/// Scan-plan that walks all `job_info` keys and yields every `(tenant, job_id)`.
fn all_jobs_pairs_plan() -> (Vec<u8>, Vec<u8>, PairExtractor) {
    let start = crate::keys::jobs_prefix();
    let end = crate::keys::end_bound(&start);
    let f: PairExtractor = Box::new(|key: &[u8]| {
        ControlFlow::Continue(
            crate::keys::parse_job_info_key(key)
                .filter(|p| !p.job_id.is_empty())
                .map(|p| (p.tenant, p.job_id)),
        )
    });
    (start, end, f)
}

/// Scan-plan for status-filtered pair resolution, covering the stored-status and
/// virtual Waiting / FutureScheduled variants across tenant-scoped and
/// cross-tenant scans. Mirrors `scan_jobs_by_status` / `scan_jobs_waiting` /
/// `scan_jobs_future_scheduled`.
fn status_pairs_scan_plan(
    tenant: Option<&str>,
    status: QueryStatusFilter,
    now_ms: i64,
) -> (Vec<u8>, Vec<u8>, PairExtractor) {
    use crate::keys;
    let inverted_now = u64::MAX - (now_ms.max(0) as u64);
    match (status, tenant) {
        // Tenant-scoped arms share one range planner with the union paths; the
        // range fully constrains status and time, so the extractor is a plain parse.
        (status, Some(t)) => {
            let (start, end) = status_index_range(t, status, now_ms);
            let tenant = t.to_string();
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_status_time_index_key(k)
                        .filter(|p| !p.job_id.is_empty())
                        .map(|p| (tenant.clone(), p.job_id)),
                )
            });
            (start, end, f)
        }
        (QueryStatusFilter::Stored(kind), None) => {
            let start = keys::idx_status_time_all_prefix();
            let end = keys::end_bound(&start);
            let status_str = kind.as_str().to_string();
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_status_time_index_key(k)
                        .filter(|p| p.status == status_str && !p.job_id.is_empty())
                        .map(|p| (p.tenant, p.job_id)),
                )
            });
            (start, end, f)
        }
        (QueryStatusFilter::Waiting, None) => {
            let start = keys::idx_status_time_all_prefix();
            let end = keys::end_bound(&start);
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_status_time_index_key(k)
                        .filter(|p| {
                            p.status == "Scheduled"
                                && p.inverted_timestamp >= inverted_now
                                && !p.job_id.is_empty()
                        })
                        .map(|p| (p.tenant, p.job_id)),
                )
            });
            (start, end, f)
        }
        (QueryStatusFilter::FutureScheduled, None) => {
            let start = keys::idx_status_time_all_prefix();
            let end = keys::end_bound(&start);
            let f: PairExtractor = Box::new(move |k: &[u8]| {
                ControlFlow::Continue(
                    keys::parse_status_time_index_key(k)
                        .filter(|p| {
                            p.status == "Scheduled"
                                && p.inverted_timestamp < inverted_now
                                && !p.job_id.is_empty()
                        })
                        .map(|p| (p.tenant, p.job_id)),
                )
            });
            (start, end, f)
        }
    }
}

/// Batch-fetch job_info and/or status records for the given pairs.
/// Only fetches what the projection actually needs.
async fn fetch_batch_data(
    shard: &JobStoreShard,
    pairs: &[(String, String)],
    needs: &ProjectionNeeds,
) -> DfResult<(
    HashMap<(String, String), JobView>,
    HashMap<(String, String), JobStatus>,
)> {
    // Keyed by (tenant, job_id): job ids are unique only per-tenant, so a
    // cross-tenant scan (FullScan with no tenant filter) can surface the same id
    // under two tenants in one batch. Keying by id alone would let one overwrite
    // the other.
    let mut jobs_map: HashMap<(String, String), JobView> = HashMap::new();
    let mut status_map: HashMap<(String, String), JobStatus> = HashMap::new();
    if !needs.need_job_info && !needs.need_any_status() && !needs.needs_existence_check {
        return Ok((jobs_map, status_map));
    }
    // Group job IDs by tenant so we can issue one batch call per tenant.
    let mut by_tenant: HashMap<String, Vec<String>> = HashMap::new();
    for (tenant, job_id) in pairs {
        by_tenant
            .entry(tenant.clone())
            .or_default()
            .push(job_id.clone());
    }
    for (tenant, ids) in &by_tenant {
        let need_jobs = needs.need_job_info || needs.needs_existence_check;
        let need_status = needs.need_any_status();
        if (need_jobs || need_status)
            && let Some(metrics) = &shard.metrics
        {
            metrics.record_query_point_lookups(shard.name(), ids.len() as u64);
        }
        let (jobs_result, status_result) = tokio::join!(
            async {
                if need_jobs {
                    shard
                        .get_jobs_batch(tenant, ids)
                        .await
                        .map_err(|e| DataFusionError::Execution(e.to_string()))
                } else {
                    Ok(HashMap::new())
                }
            },
            async {
                if need_status {
                    shard
                        .get_jobs_status_batch(tenant, ids)
                        .await
                        .map_err(|e| DataFusionError::Execution(e.to_string()))
                } else {
                    Ok(HashMap::new())
                }
            }
        );
        jobs_map.extend(
            jobs_result?
                .into_iter()
                .map(|(id, v)| ((tenant.clone(), id), v)),
        );
        status_map.extend(
            status_result?
                .into_iter()
                .map(|(id, s)| ((tenant.clone(), id), s)),
        );
    }
    Ok((jobs_map, status_map))
}

/// Build a RecordBatch for the standard path, reading columns from jobs_map
/// and status_map. `now_ms` is the query's clock snapshot for the virtual
/// Waiting/Scheduled label.
fn build_job_pairs_batch(
    projection: &SchemaRef,
    shard_id: &str,
    pairs: &[&(String, String)],
    jobs_map: &HashMap<(String, String), JobView>,
    status_map: &HashMap<(String, String), JobStatus>,
    now_ms: i64,
) -> DfResult<RecordBatch> {
    let n = pairs.len();
    if projection.fields().is_empty() {
        return make_empty_projection_batch(projection, n);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.fields().len());
    for f in projection.fields() {
        let col: ArrayRef = match f.name().as_str() {
            "shard_id" => Arc::new(StringArray::from(vec![shard_id; n])),
            "tenant" => Arc::new(StringArray::from(
                pairs.iter().map(|p| p.0.as_str()).collect::<Vec<_>>(),
            )),
            "id" => Arc::new(StringArray::from(
                pairs.iter().map(|p| p.1.as_str()).collect::<Vec<_>>(),
            )),
            "priority" => Arc::new(UInt8Array::from(
                pairs
                    .iter()
                    .map(|p| jobs_map.get(*p).map_or(0, |v| v.priority()))
                    .collect::<Vec<u8>>(),
            )),
            "enqueue_time_ms" => Arc::new(Int64Array::from(
                pairs
                    .iter()
                    .map(|p| jobs_map.get(*p).map_or(0, |v| v.enqueue_time_ms()))
                    .collect::<Vec<i64>>(),
            )),
            "payload" => Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|p| {
                        jobs_map
                            .get(*p)
                            .and_then(|v| v.payload_as_json().ok().map(|j| j.to_string()))
                    })
                    .collect::<Vec<Option<String>>>(),
            )),
            "task_group" => Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|p| {
                        jobs_map
                            .get(*p)
                            .map_or_else(String::new, |v| v.task_group().to_string())
                    })
                    .collect::<Vec<String>>(),
            )),
            "status_kind" => Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|p| status_map.get(*p).map(|s| display_status_kind(s, now_ms)))
                    .collect::<Vec<Option<String>>>(),
            )),
            "status_changed_at_ms" => Arc::new(Int64Array::from(
                pairs
                    .iter()
                    .map(|p| status_map.get(*p).map(|s| s.changed_at_ms))
                    .collect::<Vec<Option<i64>>>(),
            )),
            "current_attempt" => Arc::new(UInt32Array::from(
                pairs
                    .iter()
                    .map(|p| status_map.get(*p).and_then(current_attempt_column))
                    .collect::<Vec<Option<u32>>>(),
            )),
            "next_attempt_starts_after_ms" => Arc::new(Int64Array::from(
                pairs
                    .iter()
                    .map(|p| {
                        status_map
                            .get(*p)
                            .and_then(|s| s.next_attempt_starts_after_ms)
                    })
                    .collect::<Vec<Option<i64>>>(),
            )),
            "metadata" => build_metadata_column(pairs, jobs_map)?,
            "limits" => Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|p| jobs_map.get(*p).map(|v| limits_to_json(&v.limits())))
                    .collect::<Vec<Option<String>>>(),
            )),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "unknown column {}",
                    other
                )));
            }
        };
        cols.push(col);
    }
    RecordBatch::try_new(Arc::clone(projection), cols)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// Serialize a job's limits into a JSON array of `{limit_type, key, value}` objects
/// for display in the web UI. Each limit variant is flattened into a single display row.
fn limits_to_json(limits: &[crate::job::Limit]) -> String {
    use crate::job::Limit;
    let rows: Vec<serde_json::Value> = limits
        .iter()
        .map(|limit| match limit {
            Limit::Concurrency(c) => serde_json::json!({
                "limit_type": "Concurrency",
                "key": c.key,
                "value": c.max_concurrency.to_string(),
            }),
            Limit::RateLimit(r) => serde_json::json!({
                "limit_type": "Rate",
                "key": r.unique_key,
                "value": format!("{} per {}ms", r.limit, r.duration_ms),
            }),
            Limit::FloatingConcurrency(f) => serde_json::json!({
                "limit_type": "Floating Concurrency",
                "key": f.key,
                "value": f.default_max_concurrency.to_string(),
            }),
        })
        .collect();
    serde_json::Value::Array(rows).to_string()
}

/// Build the Arrow `Map<Utf8, Utf8>` column for job metadata key/value pairs.
fn build_metadata_column(
    pairs: &[&(String, String)],
    jobs_map: &HashMap<(String, String), JobView>,
) -> DfResult<ArrayRef> {
    use datafusion::arrow::array::{MapArray, StructArray};
    let mut keys_builder = datafusion::arrow::array::StringBuilder::new();
    let mut values_builder = datafusion::arrow::array::StringBuilder::new();
    let mut offsets: Vec<i32> = Vec::with_capacity(pairs.len() + 1);
    offsets.push(0);
    let mut total = 0i32;
    for p in pairs {
        let metadata = jobs_map.get(*p).map_or_else(Vec::new, |v| v.metadata());
        for (k, v) in &metadata {
            keys_builder.append_value(k);
            values_builder.append_value(v);
            total += 1;
        }
        offsets.push(total);
    }
    let struct_array = StructArray::try_new(
        Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(keys_builder.finish()) as ArrayRef,
            Arc::new(values_builder.finish()) as ArrayRef,
        ],
        None,
    )
    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
    Ok(Arc::new(MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            false,
        )),
        datafusion::arrow::buffer::OffsetBuffer::new(offsets.into()),
        struct_array,
        None,
        false,
    )))
}

/// Build a zero-column RecordBatch with the given row count.
/// Used for COUNT(*) and similar queries where DataFusion only needs a row tally.
fn make_empty_projection_batch(projection: &SchemaRef, row_count: usize) -> DfResult<RecordBatch> {
    RecordBatch::try_new_with_options(
        Arc::clone(projection),
        vec![],
        &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .map_err(|e| DataFusionError::Execution(e.to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueRequesterFastPathProjection {
    Empty,
    ConstantColumns,
}

fn queue_requester_fast_path_projection(
    projection: &SchemaRef,
) -> Option<QueueRequesterFastPathProjection> {
    if projection.fields().is_empty() {
        return Some(QueueRequesterFastPathProjection::Empty);
    }

    projection
        .fields()
        .iter()
        .all(|field| {
            matches!(
                field.name().as_str(),
                "shard_id" | "tenant" | "queue_name" | "entry_type"
            )
        })
        .then_some(QueueRequesterFastPathProjection::ConstantColumns)
}

fn make_queue_constant_projection_batch(
    projection: &SchemaRef,
    shard_id: &str,
    tenant: &str,
    queue: &str,
    entry_type: &str,
    row_count: usize,
) -> DfResult<RecordBatch> {
    if projection.fields().is_empty() {
        return make_empty_projection_batch(projection, row_count);
    }

    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.fields().len());
    for field in projection.fields() {
        match field.name().as_str() {
            "shard_id" => cols.push(Arc::new(StringArray::from(vec![shard_id; row_count]))),
            "tenant" => cols.push(Arc::new(StringArray::from(vec![tenant; row_count]))),
            "queue_name" => cols.push(Arc::new(StringArray::from(vec![queue; row_count]))),
            "entry_type" => cols.push(Arc::new(StringArray::from(vec![entry_type; row_count]))),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "requester fast path does not support projection column {other}"
                )));
            }
        }
    }

    RecordBatch::try_new(Arc::clone(projection), cols)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// Scanner for the queues table - reads concurrency queue data from a single shard.
pub struct QueuesScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl QueuesScanner {
    /// Create a new QueuesScanner for the given shard
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }
}

impl std::fmt::Debug for QueuesScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QueuesScanner")
    }
}

/// Row type for queue entries
#[derive(Debug, Clone)]
struct QueueEntry {
    tenant: String,
    queue_name: String,
    entry_type: String, // "holder" or "requester"
    task_id: String,
    job_id: Option<String>,
    priority: Option<u8>,
    timestamp_ms: i64,
}

impl QueuesScanner {
    /// Get the base schema for the queues table
    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("queue_name", DataType::Utf8, false),
            Field::new("entry_type", DataType::Utf8, false), // "holder" or "requester"
            Field::new("task_id", DataType::Utf8, false),
            Field::new("job_id", DataType::Utf8, true),
            Field::new("priority", DataType::UInt8, true),
            Field::new("timestamp_ms", DataType::Int64, false),
        ]))
    }
}

impl Scan for QueuesScanner {
    fn describe(&self, _decision: &ScanDecision, filters: &[Expr], limit: Option<usize>) -> String {
        let mut tenant = None;
        let mut queue = None;
        let mut entry_type = None;
        for f in filters {
            if let Some((col, val)) = parse_eq_filter(f) {
                match col.as_str() {
                    "tenant" => tenant = Some(val),
                    "queue_name" => queue = Some(val),
                    "entry_type" => entry_type = Some(val),
                    _ => {}
                }
            }
        }
        format!(
            "queues[tenant={:?}, queue={:?}, entry_type={:?}], limit={:?}",
            tenant, queue, entry_type, limit
        )
    }

    fn scan(
        &self,
        _decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        // Parse filters for tenant, queue_name, and entry_type
        let mut tenant_filter: Option<String> = None;
        let mut queue_filter: Option<String> = None;
        let mut entry_type_filter: Option<String> = None;
        for f in filters {
            if let Some((col, val)) = parse_eq_filter(f) {
                match col.as_str() {
                    "tenant" => tenant_filter = Some(val),
                    "queue_name" => queue_filter = Some(val),
                    "entry_type" => entry_type_filter = Some(val),
                    _ => {}
                }
            }
        }

        // Fast path: requester-only scans for a specific tenant + queue.
        // Filtered COUNT(*) keeps the filter columns projected because FilterExec stays above
        // our scan, so support both the empty projection and constant-column variants.
        if let Some(fast_path_projection) = queue_requester_fast_path_projection(&projection)
            && let Some(ref tenant) = tenant_filter
            && let Some(ref queue) = queue_filter
            && entry_type_filter.as_deref() == Some("requester")
        {
            let tenant = tenant.clone();
            let queue = queue.clone();
            let shard = Arc::clone(&self.shard);
            let proj_for_stream = Arc::clone(&projection);
            let stream = async_stream::try_stream! {
                let counter_key = crate::keys::concurrency_requester_counter_key(&tenant, &queue);
                let counter = shard
                    .db()
                    .get(&counter_key)
                    .await
                    .map_err(|e| exec_err(format!("failed to read requester counter: {e}")))?;
                let count = match counter {
                    Some(bytes) => {
                        crate::job_store_shard::counters::decode_counter(&bytes).max(0) as usize
                    }
                    None => {
                        // Counter missing: fall back to counting request rows directly.
                        let prefix = crate::keys::concurrency_request_prefix(&tenant, &queue);
                        let end = crate::keys::end_bound(&prefix);
                        let mut cursor = shard
                            .open_range_cursor(prefix, end, &crate::scan_options())
                            .await
                            .map_err(exec_err)?;
                        let mut scanned_count: usize = 0;
                        loop {
                            let chunk =
                                cursor.next_kv_chunk(DEFAULT_SCAN_CHUNK).await.map_err(exec_err)?;
                            if chunk.is_empty() {
                                break;
                            }
                            for kv in &chunk {
                                if crate::keys::parse_concurrency_request_key(&kv.key).is_some() {
                                    scanned_count += 1;
                                }
                            }
                        }
                        scanned_count
                    }
                };

                match fast_path_projection {
                    QueueRequesterFastPathProjection::Empty => {
                        yield make_empty_projection_batch(&proj_for_stream, count)?;
                    }
                    QueueRequesterFastPathProjection::ConstantColumns => {
                        let batch_rows = batch_size.max(1);
                        let shard_id = shard.name().to_string();
                        let mut remaining = count;
                        loop {
                            let rows = remaining.min(batch_rows);
                            if remaining == 0 && rows == 0 {
                                yield make_queue_constant_projection_batch(
                                    &proj_for_stream, &shard_id, &tenant, &queue, "requester", 0,
                                )?;
                                break;
                            }
                            yield make_queue_constant_projection_batch(
                                &proj_for_stream, &shard_id, &tenant, &queue, "requester", rows,
                            )?;
                            remaining -= rows;
                            if remaining == 0 {
                                break;
                            }
                        }
                    }
                }
            };
            return Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)));
        }

        let shard = Arc::clone(&self.shard);
        let proj_for_stream = Arc::clone(&projection);
        let stream = async_stream::try_stream! {
            let mut entries: Vec<QueueEntry> = Vec::new();

            // Scan holders using binary storekey prefix
            let holders_start = match (&tenant_filter, &queue_filter) {
                (Some(t), Some(q)) => crate::keys::concurrency_holders_queue_prefix(t, q),
                (Some(t), None) => crate::keys::concurrency_holders_tenant_prefix(t),
                (None, _) => crate::keys::concurrency_holders_prefix(),
            };
            let holders_end = crate::keys::end_bound(&holders_start);
            let mut holder_cursor = shard
                .open_range_cursor(holders_start, holders_end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            'holders: loop {
                let chunk = holder_cursor.next_kv_chunk(DEFAULT_SCAN_CHUNK).await.map_err(exec_err)?;
                if chunk.is_empty() {
                    break;
                }
                for kv in &chunk {
                    if limit.is_some_and(|l| entries.len() >= l) {
                        break 'holders;
                    }
                    if let Some(parsed) = crate::keys::parse_concurrency_holder_key(&kv.key) {
                        if let Some(ref q) = queue_filter
                            && parsed.queue != *q
                        {
                            continue;
                        }
                        let (job_id, timestamp_ms) = crate::codec::decode_holder(&kv.value)
                            .map(|h| (h.job_id, h.granted_at_ms))
                            .unwrap_or_default();
                        entries.push(QueueEntry {
                            tenant: parsed.tenant,
                            queue_name: parsed.queue,
                            entry_type: "holder".to_string(),
                            task_id: parsed.task_id,
                            job_id,
                            priority: None,
                            timestamp_ms,
                        });
                    }
                }
            }

            // Scan requests using binary storekey prefix
            let requests_start = match (&tenant_filter, &queue_filter) {
                (Some(t), Some(q)) => crate::keys::concurrency_request_prefix(t, q),
                (Some(t), None) => crate::keys::concurrency_request_tenant_prefix(t),
                (None, _) => crate::keys::concurrency_requests_prefix(),
            };
            let requests_end = crate::keys::end_bound(&requests_start);
            let mut request_cursor = shard
                .open_range_cursor(requests_start, requests_end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            'requests: loop {
                let chunk = request_cursor.next_kv_chunk(DEFAULT_SCAN_CHUNK).await.map_err(exec_err)?;
                if chunk.is_empty() {
                    break;
                }
                for kv in &chunk {
                    if limit.is_some_and(|l| entries.len() >= l) {
                        break 'requests;
                    }
                    if let Some(parsed) = crate::keys::parse_concurrency_request_key(&kv.key) {
                        if let Some(ref q) = queue_filter
                            && parsed.queue != *q
                        {
                            continue;
                        }
                        let task_id = parsed.request_id();
                        let job_id = Some(parsed.job_id.clone());
                        entries.push(QueueEntry {
                            tenant: parsed.tenant,
                            queue_name: parsed.queue,
                            entry_type: "requester".to_string(),
                            task_id,
                            job_id,
                            priority: Some(parsed.priority),
                            timestamp_ms: parsed.start_time_ms as i64,
                        });
                    }
                }
            }

            // Build record batches
            let shard_id = shard.name().to_string();
            let mut i: usize = 0;
            while i < entries.len() {
                let start = i;
                let end = std::cmp::min(entries.len(), start + batch_size);
                let batch_entries = &entries[start..end];

                // Handle empty projection (when DataFusion just needs row count)
                if proj_for_stream.fields().is_empty() {
                    yield RecordBatch::try_new_with_options(
                        Arc::clone(&proj_for_stream),
                        vec![],
                        &datafusion::arrow::record_batch::RecordBatchOptions::new()
                            .with_row_count(Some(batch_entries.len())),
                    )
                    .map_err(exec_err)?;
                    i = end;
                    continue;
                }

                let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj_for_stream.fields().len());
                for f in proj_for_stream.fields() {
                    match f.name().as_str() {
                        "shard_id" => {
                            let vals: Vec<&str> = vec![&shard_id; batch_entries.len()];
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "tenant" => {
                            let vals: Vec<&str> =
                                batch_entries.iter().map(|e| e.tenant.as_str()).collect();
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "queue_name" => {
                            let vals: Vec<&str> =
                                batch_entries.iter().map(|e| e.queue_name.as_str()).collect();
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "entry_type" => {
                            let vals: Vec<&str> =
                                batch_entries.iter().map(|e| e.entry_type.as_str()).collect();
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "task_id" => {
                            let vals: Vec<&str> =
                                batch_entries.iter().map(|e| e.task_id.as_str()).collect();
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "job_id" => {
                            let vals: Vec<Option<&str>> =
                                batch_entries.iter().map(|e| e.job_id.as_deref()).collect();
                            cols.push(Arc::new(StringArray::from(vals)));
                        }
                        "priority" => {
                            let vals: Vec<Option<u8>> =
                                batch_entries.iter().map(|e| e.priority).collect();
                            cols.push(Arc::new(UInt8Array::from(vals)));
                        }
                        "timestamp_ms" => {
                            let vals: Vec<i64> =
                                batch_entries.iter().map(|e| e.timestamp_ms).collect();
                            cols.push(Arc::new(Int64Array::from(vals)));
                        }
                        other => {
                            Err(DataFusionError::Execution(format!("unknown column {}", other)))?;
                        }
                    }
                }

                yield RecordBatch::try_new(Arc::clone(&proj_for_stream), cols).map_err(exec_err)?;
                i = end;
            }

            // If no entries, emit a single empty batch so the schema is observed.
            if entries.is_empty() {
                let empty_cols: Vec<ArrayRef> = proj_for_stream
                    .fields()
                    .iter()
                    .map(|f| -> ArrayRef {
                        match f.name().as_str() {
                            "tenant" | "queue_name" | "entry_type" | "task_id" => {
                                Arc::new(StringArray::from(Vec::<&str>::new()))
                            }
                            "job_id" => Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
                            "priority" => Arc::new(UInt8Array::from(Vec::<Option<u8>>::new())),
                            "timestamp_ms" => Arc::new(Int64Array::from(Vec::<i64>::new())),
                            _ => Arc::new(StringArray::from(Vec::<&str>::new())),
                        }
                    })
                    .collect();
                yield RecordBatch::try_new(Arc::clone(&proj_for_stream), empty_cols).map_err(exec_err)?;
            }
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)))
    }
}

/// Scanner for the tenant_counts table - reads pre-computed per-tenant, per-status counters.
pub struct TenantCountsScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl TenantCountsScanner {
    /// Create a new TenantCountsScanner for the given shard
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }

    /// Get the base schema for the tenant_counts table
    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("status_kind", DataType::Utf8, false),
            Field::new("cnt", DataType::Int64, false),
        ]))
    }
}

impl std::fmt::Debug for TenantCountsScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TenantCountsScanner")
    }
}

impl Scan for TenantCountsScanner {
    fn describe(&self, _decision: &ScanDecision, filters: &[Expr], limit: Option<usize>) -> String {
        let tenant_range = parse_tenant_counts_scan_range(filters)
            .map(|range| describe_tenant_status_counter_scan_range(&range))
            .unwrap_or_else(|| "all".to_string());
        format!("tenant_counts[{}], limit={:?}", tenant_range, limit)
    }

    fn scan(
        &self,
        _decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        _batch_size: usize,
        _limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let shard = Arc::clone(&self.shard);
        let proj = Arc::clone(&projection);
        let tenant_range = parse_tenant_counts_scan_range(filters);

        let stream = async_stream::try_stream! {
            let entries = shard
                .scan_tenant_status_counters(tenant_range)
                .await
                .map_err(exec_err)?;
            let shard_id = shard.name().to_string();
            let n = entries.len();

            if proj.fields().is_empty() {
                yield make_empty_projection_batch(&proj, n)?;
                return;
            }

            let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.fields().len());
            for f in proj.fields() {
                let col: ArrayRef = match f.name().as_str() {
                    "shard_id" => Arc::new(StringArray::from(vec![shard_id.as_str(); n])),
                    "tenant" => Arc::new(StringArray::from(
                        entries.iter().map(|(t, _, _)| t.as_str()).collect::<Vec<_>>(),
                    )),
                    "status_kind" => Arc::new(StringArray::from(
                        entries.iter().map(|(_, s, _)| s.as_str()).collect::<Vec<_>>(),
                    )),
                    "cnt" => Arc::new(Int64Array::from(
                        entries.iter().map(|(_, _, c)| *c).collect::<Vec<_>>(),
                    )),
                    other => Err(DataFusionError::Execution(format!("unknown column {}", other)))?,
                };
                cols.push(col);
            }

            yield RecordBatch::try_new(proj, cols).map_err(exec_err)?;
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)))
    }
}

/// Scanner for the queue_counts table - reads pre-computed per-queue concurrency requester
/// counters and scans holder entries (which are bounded by concurrency limits and thus fast).
pub struct QueueCountsScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl QueueCountsScanner {
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }

    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("queue_name", DataType::Utf8, false),
            Field::new("holders", DataType::Int64, false),
            Field::new("requesters", DataType::Int64, false),
            Field::new("max_concurrency", DataType::Int64, true),
            Field::new("limit_type", DataType::Utf8, true),
        ]))
    }
}

impl std::fmt::Debug for QueueCountsScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QueueCountsScanner")
    }
}

impl Scan for QueueCountsScanner {
    fn describe(&self, _decision: &ScanDecision, filters: &[Expr], limit: Option<usize>) -> String {
        let mut tenant = None;
        for f in filters {
            if let Some((col, val)) = parse_eq_filter(f)
                && col == "tenant"
            {
                tenant = Some(val);
            }
        }
        format!("queue_counts[tenant={:?}], limit={:?}", tenant, limit)
    }

    fn scan(
        &self,
        _decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        _batch_size: usize,
        _limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let mut tenant_filter: Option<String> = None;
        for f in filters {
            if let Some((col, val)) = parse_eq_filter(f)
                && col == "tenant"
            {
                tenant_filter = Some(val);
            }
        }

        let shard = Arc::clone(&self.shard);
        let proj = Arc::clone(&projection);

        let stream = async_stream::try_stream! {
            // Collect requester counts from pre-computed counters (fast)
            // and holder counts by scanning holder entries (bounded by concurrency limits).
            // queue_data: (tenant, queue) -> (holders, requesters)
            let mut queue_data: HashMap<(String, String), (i64, i64)> = HashMap::new();

            // Scan requester counters
            let requester_results = if let Some(ref tenant) = tenant_filter {
                shard
                    .scan_concurrency_requester_counters(tenant)
                    .await
                    .map(|entries| {
                        entries
                            .into_iter()
                            .map(|(queue, count)| (tenant.clone(), queue, count))
                            .collect::<Vec<_>>()
                    })
            } else {
                shard.scan_all_concurrency_requester_counters().await
            };
            for (tenant, queue, count) in requester_results.map_err(exec_err)? {
                queue_data.entry((tenant, queue)).or_insert((0, 0)).1 = count;
            }

            // Scan holder entries (bounded by concurrency limits, so fast)
            let holders_start = match &tenant_filter {
                Some(t) => crate::keys::concurrency_holders_tenant_prefix(t),
                None => crate::keys::concurrency_holders_prefix(),
            };
            let holders_end = crate::keys::end_bound(&holders_start);
            let mut holder_cursor = shard
                .open_range_cursor(holders_start, holders_end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            loop {
                let chunk = holder_cursor
                    .next_kv_chunk(DEFAULT_SCAN_CHUNK)
                    .await
                    .map_err(exec_err)?;
                if chunk.is_empty() {
                    break;
                }
                for kv in &chunk {
                    if let Some(parsed) = crate::keys::parse_concurrency_holder_key(&kv.key) {
                        queue_data
                            .entry((parsed.tenant, parsed.queue))
                            .or_insert((0, 0))
                            .0 += 1;
                    }
                }
            }

            // Read concurrency limits from the in-memory cache (populated during
            // enqueue, grant_next, and floating limit refresh — no DB scanning needed).
            let cached_limits = shard.snapshot_queue_limits();
            let mut limit_info: HashMap<(String, String), (i64, &str)> = HashMap::new();
            for cached in &cached_limits {
                if let Some(ref t) = tenant_filter
                    && cached.tenant != *t
                {
                    continue;
                }
                let lt = match cached.limit_type {
                    crate::concurrency::ConcurrencyLimitType::Fixed => "fixed",
                    crate::concurrency::ConcurrencyLimitType::Floating => "floating",
                };
                limit_info.insert(
                    (cached.tenant.clone(), cached.queue.clone()),
                    (cached.max_concurrency as i64, lt),
                );
            }

            let shard_id = shard.name().to_string();
            let entries: Vec<_> = queue_data.into_iter().collect();
            let n = entries.len();

            if proj.fields().is_empty() {
                yield make_empty_projection_batch(&proj, n)?;
                return;
            }

            let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.fields().len());
            for f in proj.fields() {
                let col: ArrayRef = match f.name().as_str() {
                    "shard_id" => Arc::new(StringArray::from(vec![shard_id.as_str(); n])),
                    "tenant" => Arc::new(StringArray::from(
                        entries.iter().map(|((t, _), _)| t.as_str()).collect::<Vec<_>>(),
                    )),
                    "queue_name" => Arc::new(StringArray::from(
                        entries.iter().map(|((_, q), _)| q.as_str()).collect::<Vec<_>>(),
                    )),
                    "holders" => Arc::new(Int64Array::from(
                        entries.iter().map(|(_, (h, _))| *h).collect::<Vec<_>>(),
                    )),
                    "requesters" => Arc::new(Int64Array::from(
                        entries.iter().map(|(_, (_, r))| *r).collect::<Vec<_>>(),
                    )),
                    "max_concurrency" => Arc::new(Int64Array::from(
                        entries
                            .iter()
                            .map(|(key, _)| limit_info.get(key).map(|(max, _)| *max))
                            .collect::<Vec<_>>(),
                    )),
                    "limit_type" => Arc::new(StringArray::from(
                        entries
                            .iter()
                            .map(|(key, _)| limit_info.get(key).map(|(_, lt)| *lt))
                            .collect::<Vec<_>>(),
                    )),
                    other => Err(DataFusionError::Execution(format!("unknown column {}", other)))?,
                };
                cols.push(col);
            }

            yield RecordBatch::try_new(proj, cols).map_err(exec_err)?;
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)))
    }
}

/// Scanner for the tasks table - reads task queue entries from a single shard.
///
/// This table exposes the internal task queue for debugging purposes. Performance may be
/// poor for large datasets unless queries are carefully constructed. For best performance,
/// filter by `task_group` and optionally a `start_time_ms` range, which mirrors the
/// access pattern used by the task broker.
///
/// Schema: shard_id, tenant, task_group, start_time_ms, priority, job_id, attempt, variant_type, task_id, held_queues
pub struct TasksScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl TasksScanner {
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }

    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("task_group", DataType::Utf8, false),
            Field::new("start_time_ms", DataType::Int64, false),
            Field::new("priority", DataType::UInt8, false),
            Field::new("job_id", DataType::Utf8, false),
            Field::new("attempt", DataType::UInt32, false),
            Field::new("variant_type", DataType::Utf8, false),
            Field::new("task_id", DataType::Utf8, false),
            Field::new("held_queues", DataType::Utf8, false),
        ]))
    }
}

impl std::fmt::Debug for TasksScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TasksScanner")
    }
}

/// Scan strategy for the tasks table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TasksScanStrategy {
    /// Scan a specific task group, optionally bounded by a time range.
    /// This is the fast path matching the task broker's access pattern.
    TaskGroupScan {
        task_group: String,
        start_time_lower: Option<i64>,
        start_time_upper: Option<i64>,
    },
    /// Full scan across all task groups, optionally filtered by tenant (post-filter).
    FullScan,
}

impl std::fmt::Display for TasksScanStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TasksScanStrategy::TaskGroupScan {
                task_group,
                start_time_lower,
                start_time_upper,
            } => {
                write!(
                    f,
                    "TaskGroupScan(task_group={:?}, time_lower={:?}, time_upper={:?})",
                    task_group, start_time_lower, start_time_upper
                )
            }
            TasksScanStrategy::FullScan => write!(f, "FullScan"),
        }
    }
}

/// Parse filters into a TasksScanStrategy.
pub fn parse_tasks_scan_strategy(filters: &[Expr]) -> TasksScanStrategy {
    let mut task_group: Option<String> = None;
    let mut time_lower: Option<i64> = None;
    let mut time_upper: Option<i64> = None;

    for f in filters {
        if let Some((col, val)) = parse_eq_filter(f) {
            if col == "task_group" {
                task_group = Some(val);
            }
        } else if let Some((col, op, val)) = parse_i64_comparison_filter(f)
            && col == "start_time_ms"
        {
            match op {
                I64ComparisonOp::Eq => {
                    time_lower = Some(val);
                    time_upper = Some(val);
                }
                I64ComparisonOp::Gt => {
                    time_lower = Some(val.saturating_add(1));
                }
                I64ComparisonOp::GtEq => {
                    time_lower = Some(val);
                }
                I64ComparisonOp::Lt => {
                    time_upper = Some(val.saturating_sub(1));
                }
                I64ComparisonOp::LtEq => {
                    time_upper = Some(val);
                }
            }
        }
    }

    if let Some(task_group) = task_group {
        TasksScanStrategy::TaskGroupScan {
            task_group,
            start_time_lower: time_lower,
            start_time_upper: time_upper,
        }
    } else {
        TasksScanStrategy::FullScan
    }
}

/// Classify task filters for pushdown.
pub fn classify_tasks_filters(filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
    let unqualified_filters: Vec<Expr> = filters.iter().map(|f| unqualify_expr(f)).collect();
    let strategy = parse_tasks_scan_strategy(&unqualified_filters);

    filters
        .iter()
        .map(|f| {
            let unqualified = unqualify_expr(f);
            if let Some((col, _)) = parse_eq_filter(&unqualified) {
                match strategy {
                    TasksScanStrategy::TaskGroupScan { .. } if col == "task_group" => {
                        TableProviderFilterPushDown::Exact
                    }
                    _ => TableProviderFilterPushDown::Inexact,
                }
            } else if let Some((col, ..)) = parse_i64_comparison_filter(&unqualified) {
                match strategy {
                    TasksScanStrategy::TaskGroupScan { .. } if col == "start_time_ms" => {
                        TableProviderFilterPushDown::Exact
                    }
                    _ => TableProviderFilterPushDown::Inexact,
                }
            } else {
                TableProviderFilterPushDown::Inexact
            }
        })
        .collect()
}

fn variant_type_name(vt: crate::fb::silo::fb::TaskVariant) -> &'static str {
    use crate::fb::silo::fb::TaskVariant;
    match vt {
        TaskVariant::RunAttempt => "RunAttempt",
        TaskVariant::RequestTicket => "RequestTicket",
        TaskVariant::CheckRateLimit => "CheckRateLimit",
        TaskVariant::RefreshFloatingLimit => "RefreshFloatingLimit",
        _ => "Unknown",
    }
}

impl Scan for TasksScanner {
    fn describe(&self, _decision: &ScanDecision, filters: &[Expr], limit: Option<usize>) -> String {
        let strategy = parse_tasks_scan_strategy(filters);
        format!("tasks[{}], limit={:?}", strategy, limit)
    }

    fn classify_filters(&self, filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
        classify_tasks_filters(filters)
    }

    fn scan(
        &self,
        _decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let strategy = parse_tasks_scan_strategy(filters);
        let shard = Arc::clone(&self.shard);
        let proj = Arc::clone(&projection);

        let stream = async_stream::try_stream! {
            // Determine scan range based on strategy
            let (start, end) = match &strategy {
                TasksScanStrategy::TaskGroupScan {
                    task_group,
                    start_time_lower,
                    ..
                } => {
                    let start = if let Some(lower) = start_time_lower {
                        // Encode a key with the lower time bound (priority=0, empty job_id, attempt=0, epoch=0)
                        crate::keys::task_key(task_group, *lower, 0, "", 0, 0)
                    } else {
                        crate::keys::task_group_prefix(task_group)
                    };
                    let end = crate::keys::end_bound(&crate::keys::task_group_prefix(task_group));
                    (start, end)
                }
                TasksScanStrategy::FullScan => {
                    let start = crate::keys::tasks_prefix();
                    let end = crate::keys::end_bound(&start);
                    (start, end)
                }
            };

            // Extract upper time bound for early termination in TaskGroupScan
            let time_upper = match &strategy {
                TasksScanStrategy::TaskGroupScan {
                    start_time_upper, ..
                } => *start_time_upper,
                _ => None,
            };

            let mut cursor = shard
                .open_range_cursor(start, end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            let shard_id = shard.name().to_string();
            let mut buf: VecDeque<KeyValue> = VecDeque::new();
            let mut exhausted = false;
            let mut stop = false; // set when the upper time bound is crossed
            let mut total_emitted: usize = 0;

            // Collect rows in batches
            loop {
                if stop {
                    break;
                }
                if limit.is_some_and(|l| total_emitted >= l) {
                    break;
                }

                let remaining = limit.map(|l| l - total_emitted).unwrap_or(batch_size);
                let target = remaining.min(batch_size).max(1);

                let mut shard_ids = Vec::with_capacity(target);
                let mut tenants = Vec::with_capacity(target);
                let mut task_groups = Vec::with_capacity(target);
                let mut start_times = Vec::with_capacity(target);
                let mut priorities = Vec::with_capacity(target);
                let mut job_ids = Vec::with_capacity(target);
                let mut attempts = Vec::with_capacity(target);
                let mut variant_types = Vec::with_capacity(target);
                let mut task_ids = Vec::with_capacity(target);
                let mut held_queues_strs = Vec::with_capacity(target);

                let mut batch_count: usize = 0;

                while batch_count < target {
                    if buf.is_empty() {
                        if exhausted {
                            break;
                        }
                        let chunk = cursor
                            .next_kv_chunk(batch_size.max(DEFAULT_SCAN_CHUNK))
                            .await
                            .map_err(exec_err)?;
                        if chunk.is_empty() {
                            exhausted = true;
                            break;
                        }
                        buf.extend(chunk);
                    }
                    let kv = buf.pop_front().expect("buffer non-empty");

                    let Some(parsed) = crate::keys::parse_task_key(&kv.key) else {
                        continue;
                    };

                    // Early termination: if we have an upper time bound and the key's
                    // time exceeds it, stop scanning (keys are ordered by time within a group)
                    if let Some(upper) = time_upper
                        && parsed.start_time_ms > upper as u64
                    {
                        stop = true;
                        break;
                    }

                    // Decode the task value to get tenant and variant_type
                    let decoded = match crate::codec::decode_task_validated(
                        bytes::Bytes::copy_from_slice(&kv.value),
                    ) {
                        Ok(d) => d,
                        Err(_) => continue,
                    };

                    shard_ids.push(shard_id.clone());
                    tenants.push(decoded.tenant().to_string());
                    task_groups.push(parsed.task_group.clone());
                    start_times.push(parsed.start_time_ms as i64);
                    priorities.push(parsed.priority);
                    job_ids.push(parsed.job_id.clone());
                    attempts.push(parsed.attempt);
                    variant_types.push(variant_type_name(decoded.variant_type()).to_string());

                    // Per-variant: pull task_id and (for RunAttempt) the held_queues list.
                    let (task_id_str, held_str) = match decoded.variant_type() {
                        crate::fb::silo::fb::TaskVariant::RunAttempt => {
                            let ra = decoded.as_run_attempt();
                            let tid = ra.and_then(|r| r.id()).unwrap_or_default().to_string();
                            let held = ra
                                .and_then(|r| r.held_queues())
                                .map(|v| v.iter().collect::<Vec<&str>>().join(","))
                                .unwrap_or_default();
                            (tid, held)
                        }
                        crate::fb::silo::fb::TaskVariant::RequestTicket => {
                            let rt = decoded.as_request_ticket();
                            let tid = rt.and_then(|r| r.task_id()).unwrap_or_default().to_string();
                            let held = rt
                                .and_then(|r| r.held_queues())
                                .map(|v| v.iter().collect::<Vec<&str>>().join(","))
                                .unwrap_or_default();
                            (tid, held)
                        }
                        crate::fb::silo::fb::TaskVariant::CheckRateLimit => {
                            let cr = decoded.as_check_rate_limit();
                            let tid = cr.and_then(|r| r.task_id()).unwrap_or_default().to_string();
                            let held = cr
                                .and_then(|r| r.held_queues())
                                .map(|v| v.iter().collect::<Vec<&str>>().join(","))
                                .unwrap_or_default();
                            (tid, held)
                        }
                        _ => (String::new(), String::new()),
                    };
                    task_ids.push(task_id_str);
                    held_queues_strs.push(held_str);

                    batch_count += 1;
                }

                if batch_count == 0 {
                    break;
                }

                total_emitted += batch_count;

                if proj.fields().is_empty() {
                    yield make_empty_projection_batch(&proj, batch_count)?;
                    continue;
                }

                let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.fields().len());
                for f in proj.fields() {
                    let col: ArrayRef = match f.name().as_str() {
                        "shard_id" => Arc::new(StringArray::from(shard_ids.clone())),
                        "tenant" => Arc::new(StringArray::from(tenants.clone())),
                        "task_group" => Arc::new(StringArray::from(task_groups.clone())),
                        "start_time_ms" => Arc::new(Int64Array::from(start_times.clone())),
                        "priority" => Arc::new(UInt8Array::from(priorities.clone())),
                        "job_id" => Arc::new(StringArray::from(job_ids.clone())),
                        "attempt" => Arc::new(UInt32Array::from(attempts.clone())),
                        "variant_type" => Arc::new(StringArray::from(variant_types.clone())),
                        "task_id" => Arc::new(StringArray::from(task_ids.clone())),
                        "held_queues" => Arc::new(StringArray::from(held_queues_strs.clone())),
                        other => {
                            Err(DataFusionError::Execution(format!(
                                "unknown tasks column: {}",
                                other
                            )))?
                        }
                    };
                    cols.push(col);
                }

                yield RecordBatch::try_new(Arc::clone(&proj), cols).map_err(exec_err)?;
            }
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)))
    }
}

/// Scanner for the `floating_refresh_tasks` table over the refresh index:
/// one row per floating queue with a pending cap refresh, keyed by
/// `(task_group, tenant, queue_key)`. `task_group` and `tenant` equality
/// filters push down as key prefix bounds; `tenant` narrows the prefix only
/// together with `task_group`.
///
/// Schema: shard_id, task_group, tenant, queue_key, task_id, not_before_ms,
/// current_max_concurrency, last_refreshed_at_ms
pub struct FloatingRefreshTasksScanner {
    pub(crate) shard: Arc<JobStoreShard>,
}

impl FloatingRefreshTasksScanner {
    pub fn new(shard: Arc<JobStoreShard>) -> Self {
        Self { shard }
    }

    pub fn base_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("shard_id", DataType::Utf8, false),
            Field::new("task_group", DataType::Utf8, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("queue_key", DataType::Utf8, false),
            Field::new("task_id", DataType::Utf8, false),
            Field::new("not_before_ms", DataType::Int64, true),
            Field::new("current_max_concurrency", DataType::UInt32, false),
            Field::new("last_refreshed_at_ms", DataType::Int64, false),
        ]))
    }
}

impl std::fmt::Debug for FloatingRefreshTasksScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FloatingRefreshTasksScanner")
    }
}

/// Scan strategy for the `floating_refresh_tasks` table: the key prefix the
/// pushed-down equality filters bound the scan to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FloatingRefreshTasksScanStrategy {
    /// Scan one task group, optionally one tenant within it.
    Prefix {
        task_group: String,
        tenant: Option<String>,
    },
    /// Scan the whole index.
    FullScan,
}

impl std::fmt::Display for FloatingRefreshTasksScanStrategy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FloatingRefreshTasksScanStrategy::Prefix { task_group, tenant } => {
                write!(
                    f,
                    "Prefix(task_group={:?}, tenant={:?})",
                    task_group, tenant
                )
            }
            FloatingRefreshTasksScanStrategy::FullScan => write!(f, "FullScan"),
        }
    }
}

/// Parse filters into a `FloatingRefreshTasksScanStrategy`.
pub fn parse_floating_refresh_tasks_scan_strategy(
    filters: &[Expr],
) -> FloatingRefreshTasksScanStrategy {
    let mut task_group: Option<String> = None;
    let mut tenant: Option<String> = None;
    for f in filters {
        if let Some((col, val)) = parse_eq_filter(f) {
            match col.as_str() {
                "task_group" => task_group = Some(val),
                "tenant" => tenant = Some(val),
                _ => {}
            }
        }
    }
    match task_group {
        Some(task_group) => FloatingRefreshTasksScanStrategy::Prefix { task_group, tenant },
        None => FloatingRefreshTasksScanStrategy::FullScan,
    }
}

/// Classify `floating_refresh_tasks` filters for pushdown: the equalities
/// the prefix scan answers are Exact, everything else is re-applied.
pub fn classify_floating_refresh_tasks_filters(
    filters: &[&Expr],
) -> Vec<TableProviderFilterPushDown> {
    let unqualified_filters: Vec<Expr> = filters.iter().map(|f| unqualify_expr(f)).collect();
    let strategy = parse_floating_refresh_tasks_scan_strategy(&unqualified_filters);
    filters
        .iter()
        .map(|f| {
            let exact = match (&strategy, parse_eq_filter(&unqualify_expr(f))) {
                (FloatingRefreshTasksScanStrategy::Prefix { task_group, .. }, Some((col, val)))
                    if col == "task_group" =>
                {
                    *task_group == val
                }
                (FloatingRefreshTasksScanStrategy::Prefix { tenant, .. }, Some((col, val)))
                    if col == "tenant" =>
                {
                    tenant.as_deref() == Some(val.as_str())
                }
                _ => false,
            };
            if exact {
                TableProviderFilterPushDown::Exact
            } else {
                TableProviderFilterPushDown::Inexact
            }
        })
        .collect()
}

impl Scan for FloatingRefreshTasksScanner {
    fn describe(&self, _decision: &ScanDecision, filters: &[Expr], limit: Option<usize>) -> String {
        let strategy = parse_floating_refresh_tasks_scan_strategy(filters);
        format!("floating_refresh_tasks[{}], limit={:?}", strategy, limit)
    }

    fn classify_filters(&self, filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
        classify_floating_refresh_tasks_filters(filters)
    }

    fn scan(
        &self,
        _decision: &ScanDecision,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let strategy = parse_floating_refresh_tasks_scan_strategy(filters);
        let shard = Arc::clone(&self.shard);
        let proj = Arc::clone(&projection);

        let stream = async_stream::try_stream! {
            let start = match &strategy {
                FloatingRefreshTasksScanStrategy::Prefix {
                    task_group,
                    tenant: Some(tenant),
                } => crate::keys::refresh_task_tenant_prefix(task_group, tenant),
                FloatingRefreshTasksScanStrategy::Prefix { task_group, tenant: None } => {
                    crate::keys::refresh_task_group_prefix(task_group)
                }
                FloatingRefreshTasksScanStrategy::FullScan => crate::keys::refresh_tasks_prefix(),
            };
            let end = crate::keys::end_bound(&start);

            let mut cursor = shard
                .open_range_cursor(start, end, &crate::scan_options())
                .await
                .map_err(exec_err)?;
            let shard_id = shard.name().to_string();
            let mut buf: VecDeque<KeyValue> = VecDeque::new();
            let mut exhausted = false;
            let mut total_emitted: usize = 0;

            loop {
                if limit.is_some_and(|l| total_emitted >= l) {
                    break;
                }
                let remaining = limit.map(|l| l - total_emitted).unwrap_or(batch_size);
                let target = remaining.min(batch_size).max(1);

                let mut shard_ids = Vec::with_capacity(target);
                let mut task_groups = Vec::with_capacity(target);
                let mut tenants = Vec::with_capacity(target);
                let mut queue_keys = Vec::with_capacity(target);
                let mut task_ids = Vec::with_capacity(target);
                let mut not_befores: Vec<Option<i64>> = Vec::with_capacity(target);
                let mut current_maxes = Vec::with_capacity(target);
                let mut last_refreshed = Vec::with_capacity(target);
                let mut batch_count: usize = 0;

                while batch_count < target {
                    if buf.is_empty() {
                        if exhausted {
                            break;
                        }
                        let chunk = cursor
                            .next_kv_chunk(batch_size.max(DEFAULT_SCAN_CHUNK))
                            .await
                            .map_err(exec_err)?;
                        if chunk.is_empty() {
                            exhausted = true;
                            break;
                        }
                        buf.extend(chunk);
                    }
                    let kv = buf.pop_front().expect("buffer non-empty");
                    let Some(parsed) = crate::keys::parse_refresh_task_key(&kv.key) else {
                        continue;
                    };
                    let decoded = match crate::codec::decode_task_validated(
                        bytes::Bytes::copy_from_slice(&kv.value),
                    ) {
                        Ok(d) => d,
                        Err(_) => continue,
                    };
                    let Some(rfl) = decoded.as_refresh_floating_limit() else {
                        continue;
                    };

                    shard_ids.push(shard_id.clone());
                    task_groups.push(parsed.task_group);
                    tenants.push(parsed.tenant);
                    queue_keys.push(parsed.queue_key);
                    task_ids.push(rfl.task_id().unwrap_or_default().to_string());
                    not_befores.push(rfl.not_before_ms());
                    current_maxes.push(rfl.current_max_concurrency());
                    last_refreshed.push(rfl.last_refreshed_at_ms());
                    batch_count += 1;
                }

                if batch_count == 0 {
                    break;
                }
                total_emitted += batch_count;

                if proj.fields().is_empty() {
                    yield make_empty_projection_batch(&proj, batch_count)?;
                    continue;
                }

                let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.fields().len());
                for f in proj.fields() {
                    let col: ArrayRef = match f.name().as_str() {
                        "shard_id" => Arc::new(StringArray::from(shard_ids.clone())),
                        "task_group" => Arc::new(StringArray::from(task_groups.clone())),
                        "tenant" => Arc::new(StringArray::from(tenants.clone())),
                        "queue_key" => Arc::new(StringArray::from(queue_keys.clone())),
                        "task_id" => Arc::new(StringArray::from(task_ids.clone())),
                        "not_before_ms" => Arc::new(Int64Array::from(not_befores.clone())),
                        "current_max_concurrency" => {
                            Arc::new(UInt32Array::from(current_maxes.clone()))
                        }
                        "last_refreshed_at_ms" => Arc::new(Int64Array::from(last_refreshed.clone())),
                        other => Err(DataFusionError::Execution(format!(
                            "unknown floating_refresh_tasks column: {}",
                            other
                        )))?,
                    };
                    cols.push(col);
                }

                yield RecordBatch::try_new(Arc::clone(&proj), cols).map_err(exec_err)?;
            }
        };

        Box::pin(RecordBatchStreamAdapter::new(projection, Box::pin(stream)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum I64ComparisonOp {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

fn parse_i64_comparison_filter(expr: &Expr) -> Option<(String, I64ComparisonOp, i64)> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match (&**left, &**right) {
            (Expr::Column(c), Expr::Literal(s, _)) => i64_comparison_op(op)
                .zip(literal_to_i64(s))
                .map(|(cmp, value)| (c.flat_name().to_string(), cmp, value)),
            (Expr::Literal(s, _), Expr::Column(c)) => inverted_i64_comparison_op(op)
                .zip(literal_to_i64(s))
                .map(|(cmp, value)| (c.flat_name().to_string(), cmp, value)),
            _ => None,
        },
        _ => None,
    }
}

/// The expression under any cast DataFusion inserted for type coercion.
fn strip_cast(expr: &Expr) -> &Expr {
    match expr {
        Expr::Cast(cast) => strip_cast(&cast.expr),
        other => other,
    }
}

/// An integer comparison between a column and a literal, with either
/// operand on either side and a cast allowed around each: the shape a
/// `column <op> <literal or bound value>` predicate takes after coercion.
fn parse_int_comparison(expr: &Expr) -> Option<(String, I64ComparisonOp, i64)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    match (strip_cast(left), strip_cast(right)) {
        (Expr::Column(c), Expr::Literal(s, _)) => i64_comparison_op(op)
            .zip(literal_to_i64(s))
            .map(|(cmp, value)| (c.name.clone(), cmp, value)),
        (Expr::Literal(s, _), Expr::Column(c)) => inverted_i64_comparison_op(op)
            .zip(literal_to_i64(s))
            .map(|(cmp, value)| (c.name.clone(), cmp, value)),
        _ => None,
    }
}

/// The value of a `priority = <value>` pin.
fn parse_priority_pin(expr: &Expr) -> Option<i64> {
    parse_int_comparison(expr)
        .filter(|(col, op, _)| col == "priority" && *op == I64ComparisonOp::Eq)
        .map(|(_, _, value)| value)
}

/// The `current_attempt` pin an expression is: `= 1` selects first
/// attempts; `> 1` or `>= 2` selects retries. Any other comparison on the
/// column is not a pin.
fn parse_attempt_pin(expr: &Expr) -> Option<AttemptPin> {
    let (col, op, value) = parse_int_comparison(expr)?;
    if col != "current_attempt" {
        return None;
    }
    match (op, value) {
        (I64ComparisonOp::Eq, 1) => Some(AttemptPin::First),
        (I64ComparisonOp::Gt, 1) | (I64ComparisonOp::GtEq, 2) => Some(AttemptPin::Retry),
        _ => None,
    }
}

fn i64_comparison_op(op: &Operator) -> Option<I64ComparisonOp> {
    match op {
        Operator::Eq => Some(I64ComparisonOp::Eq),
        Operator::Lt => Some(I64ComparisonOp::Lt),
        Operator::LtEq => Some(I64ComparisonOp::LtEq),
        Operator::Gt => Some(I64ComparisonOp::Gt),
        Operator::GtEq => Some(I64ComparisonOp::GtEq),
        _ => None,
    }
}

fn inverted_i64_comparison_op(op: &Operator) -> Option<I64ComparisonOp> {
    match op {
        Operator::Eq => Some(I64ComparisonOp::Eq),
        Operator::Lt => Some(I64ComparisonOp::Gt),
        Operator::LtEq => Some(I64ComparisonOp::GtEq),
        Operator::Gt => Some(I64ComparisonOp::Lt),
        Operator::GtEq => Some(I64ComparisonOp::LtEq),
        _ => None,
    }
}

fn literal_to_i64(s: &datafusion::scalar::ScalarValue) -> Option<i64> {
    use datafusion::scalar::ScalarValue;
    match s {
        ScalarValue::Int8(Some(v)) => Some(*v as i64),
        ScalarValue::Int16(Some(v)) => Some(*v as i64),
        ScalarValue::Int32(Some(v)) => Some(*v as i64),
        ScalarValue::Int64(Some(v)) => Some(*v),
        ScalarValue::UInt8(Some(v)) => Some(*v as i64),
        ScalarValue::UInt16(Some(v)) => Some(*v as i64),
        ScalarValue::UInt32(Some(v)) => Some(*v as i64),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok(),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StringComparisonOp {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

fn parse_eq_filter(expr: &Expr) -> Option<(String, String)> {
    // Match forms: col("x") = lit("v") or lit = col
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Eq => {
            match (&**left, &**right) {
                (Expr::Column(c), Expr::Literal(s, _)) => {
                    literal_to_string(s).map(|v| (c.flat_name().to_string(), v))
                }
                (Expr::Literal(s, _), Expr::Column(c)) => {
                    literal_to_string(s).map(|v| (c.flat_name().to_string(), v))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn parse_string_comparison_filter(expr: &Expr) -> Option<(String, StringComparisonOp, String)> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match (&**left, &**right) {
            (Expr::Column(c), Expr::Literal(s, _)) => string_comparison_op(op)
                .zip(literal_to_string(s))
                .map(|(cmp, value)| (c.flat_name().to_string(), cmp, value)),
            (Expr::Literal(s, _), Expr::Column(c)) => inverted_string_comparison_op(op)
                .zip(literal_to_string(s))
                .map(|(cmp, value)| (c.flat_name().to_string(), cmp, value)),
            _ => None,
        },
        _ => None,
    }
}

fn string_comparison_op(op: &Operator) -> Option<StringComparisonOp> {
    match op {
        Operator::Eq => Some(StringComparisonOp::Eq),
        Operator::Lt => Some(StringComparisonOp::Lt),
        Operator::LtEq => Some(StringComparisonOp::LtEq),
        Operator::Gt => Some(StringComparisonOp::Gt),
        Operator::GtEq => Some(StringComparisonOp::GtEq),
        _ => None,
    }
}

fn inverted_string_comparison_op(op: &Operator) -> Option<StringComparisonOp> {
    match op {
        Operator::Eq => Some(StringComparisonOp::Eq),
        Operator::Lt => Some(StringComparisonOp::Gt),
        Operator::LtEq => Some(StringComparisonOp::GtEq),
        Operator::Gt => Some(StringComparisonOp::Lt),
        Operator::GtEq => Some(StringComparisonOp::LtEq),
        _ => None,
    }
}

fn parse_tenant_counts_scan_range(filters: &[Expr]) -> Option<TenantStatusCounterScanRange> {
    let mut lower: Option<(String, bool)> = None;
    let mut upper: Option<(String, bool)> = None;
    let mut saw_tenant_filter = false;

    for filter in filters {
        let Some((col, op, value)) = parse_string_comparison_filter(filter) else {
            continue;
        };
        if col != "tenant" {
            continue;
        }

        saw_tenant_filter = true;
        match op {
            StringComparisonOp::Eq => {
                update_lower_string_bound(&mut lower, value.clone(), true);
                update_upper_string_bound(&mut upper, value, true);
            }
            StringComparisonOp::Gt => update_lower_string_bound(&mut lower, value, false),
            StringComparisonOp::GtEq => update_lower_string_bound(&mut lower, value, true),
            StringComparisonOp::Lt => update_upper_string_bound(&mut upper, value, false),
            StringComparisonOp::LtEq => update_upper_string_bound(&mut upper, value, true),
        }
    }

    saw_tenant_filter.then(|| TenantStatusCounterScanRange {
        start_tenant: lower.as_ref().map(|(value, _)| value.clone()),
        start_inclusive: lower
            .as_ref()
            .map(|(_, inclusive)| *inclusive)
            .unwrap_or(true),
        end_tenant: upper.as_ref().map(|(value, _)| value.clone()),
        end_inclusive: upper
            .as_ref()
            .map(|(_, inclusive)| *inclusive)
            .unwrap_or(true),
    })
}

fn update_lower_string_bound(bound: &mut Option<(String, bool)>, value: String, inclusive: bool) {
    match bound {
        Some((current_value, current_inclusive)) => match value.cmp(current_value) {
            std::cmp::Ordering::Greater => {
                *bound = Some((value, inclusive));
            }
            std::cmp::Ordering::Equal => {
                *current_inclusive &= inclusive;
            }
            std::cmp::Ordering::Less => {}
        },
        None => *bound = Some((value, inclusive)),
    }
}

fn update_upper_string_bound(bound: &mut Option<(String, bool)>, value: String, inclusive: bool) {
    match bound {
        Some((current_value, current_inclusive)) => match value.cmp(current_value) {
            std::cmp::Ordering::Less => {
                *bound = Some((value, inclusive));
            }
            std::cmp::Ordering::Equal => {
                *current_inclusive &= inclusive;
            }
            std::cmp::Ordering::Greater => {}
        },
        None => *bound = Some((value, inclusive)),
    }
}

fn describe_tenant_status_counter_scan_range(range: &TenantStatusCounterScanRange) -> String {
    if range.start_inclusive
        && range.end_inclusive
        && range.start_tenant.is_some()
        && range.start_tenant == range.end_tenant
        && let Some(tenant) = range.start_tenant.as_ref()
    {
        return format!("tenant={:?}", tenant);
    }

    let mut parts = Vec::new();

    if let Some(tenant) = &range.start_tenant {
        parts.push(if range.start_inclusive {
            format!("tenant>={:?}", tenant)
        } else {
            format!("tenant>{:?}", tenant)
        });
    }

    if let Some(tenant) = &range.end_tenant {
        parts.push(if range.end_inclusive {
            format!("tenant<={:?}", tenant)
        } else {
            format!("tenant<{:?}", tenant)
        });
    }

    if parts.is_empty() {
        "all".to_string()
    } else {
        parts.join(", ")
    }
}

// Parse metadata equality filter patterns and return (key, value)
fn parse_metadata_eq_filter(expr: &Expr) -> Option<(String, String)> {
    use datafusion::scalar::ScalarValue;
    // Match: element_at(metadata, 'k') = 'v'
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Eq => {
            // Helper to extract literal string
            let lit_str = |s: &ScalarValue| match s {
                ScalarValue::Utf8(Some(v)) => Some(v.clone()),
                ScalarValue::LargeUtf8(Some(v)) => Some(v.clone()),
                _ => None,
            };

            // Try left is indexed metadata, right is literal
            if let Some(key) = extract_metadata_key_from_expr(left.as_ref())
                && let Expr::Literal(s, _) = right.as_ref()
                && let Some(val) = lit_str(s)
            {
                return Some((key, val));
            }
            // Or right is indexed metadata, left is literal
            if let Some(key) = extract_metadata_key_from_expr(right.as_ref())
                && let Expr::Literal(s, _) = left.as_ref()
                && let Some(val) = lit_str(s)
            {
                return Some((key, val));
            }
            None
        }
        _ => None,
    }
}

// Support array_contains(element_at(metadata, 'key'), 'value') which DataFusion uses for Map lookups
fn parse_metadata_contains_filter(expr: &Expr) -> Option<(String, String)> {
    use datafusion::scalar::ScalarValue;

    // Match: array_contains(element_at(metadata, 'key'), 'value')
    if let Expr::ScalarFunction(func) = expr {
        // Check if this is array_contains (DataFusion may rename to array_has)
        if (func.func.name() == "array_contains" || func.func.name() == "array_has")
            && func.args.len() == 2
        {
            // First arg should be element_at(metadata, 'key')
            if let Some(key) = extract_metadata_key_from_expr(&func.args[0]) {
                // Second arg should be the literal value
                if let Expr::Literal(
                    ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)),
                    _,
                ) = &func.args[1]
                {
                    return Some((key, v.clone()));
                }
            }
        }
    }
    None
}

/// Parse metadata prefix filter patterns and return (key, value_prefix).
/// Matches:
///   - `starts_with(array_any_value(element_at(metadata, 'key')), 'prefix')` — ScalarFunction
///   - `starts_with(element_at(metadata, 'key'), 'prefix')` — also accepted
///   - `array_any_value(element_at(metadata, 'key')) LIKE 'prefix%'` — Like expression with simple prefix
///   - `element_at(metadata, 'key') LIKE 'prefix%'` — also accepted
fn parse_metadata_prefix_filter(expr: &Expr) -> Option<(String, String)> {
    use datafusion::scalar::ScalarValue;

    // Match: starts_with(array_any_value(element_at(metadata, 'key')), 'prefix')
    if let Expr::ScalarFunction(func) = expr
        && func.func.name() == "starts_with"
        && func.args.len() == 2
        && let Some(key) = extract_metadata_key_from_expr(&func.args[0])
        && let Expr::Literal(ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)), _) =
            &func.args[1]
    {
        return Some((key, v.clone()));
    }

    // Match: array_any_value(element_at(metadata, 'key')) LIKE 'prefix%'
    // DataFusion rewrites starts_with(x, 'prefix') to x LIKE 'prefix%'
    if let Expr::Like(like) = expr
        && !like.negated
        && !like.case_insensitive
        && like.escape_char.is_none()
        && let Some(key) = extract_metadata_key_from_expr(&like.expr)
        && let Expr::Literal(
            ScalarValue::Utf8(Some(pattern)) | ScalarValue::LargeUtf8(Some(pattern)),
            _,
        ) = like.pattern.as_ref()
        && pattern.ends_with('%')
    {
        let prefix = &pattern[..pattern.len() - 1];
        if !prefix.contains('%') && !prefix.contains('_') {
            return Some((key.clone(), prefix.to_string()));
        }
    }

    None
}

// Extract metadata key from element_at(metadata, 'key') expressions using AST traversal.
// Also handles array_any_value(element_at(metadata, 'key')) which is needed when
// the caller requires a scalar Utf8 instead of the List<Utf8> that element_at returns on Maps.
fn extract_metadata_key_from_expr(expr: &Expr) -> Option<String> {
    use datafusion::scalar::ScalarValue;

    if let Expr::ScalarFunction(func) = expr {
        let name = func.func.name();
        // element_at(metadata, 'key') or map_extract(metadata, 'key')
        // DataFusion may rename element_at to map_extract during planning.
        if (name == "element_at" || name == "map_extract")
            && func.args.len() == 2
            && let Expr::Column(col) = &func.args[0]
            && col.name == "metadata"
            && let Expr::Literal(ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)), _) =
                &func.args[1]
        {
            return Some(v.clone());
        }
        // array_any_value(element_at(metadata, 'key')) - unwraps List<Utf8> to Utf8
        if name == "array_any_value" && func.args.len() == 1 {
            return extract_metadata_key_from_expr(&func.args[0]);
        }
    }
    None
}

fn literal_to_string(s: &datafusion::scalar::ScalarValue) -> Option<String> {
    use datafusion::scalar::ScalarValue;
    match s {
        ScalarValue::Utf8(Some(v)) => Some(v.clone()),
        ScalarValue::LargeUtf8(Some(v)) => Some(v.clone()),
        _ => None,
    }
}

/// Represents the different status filters that can be used in WHERE clauses.
/// Waiting and Scheduled are virtual statuses derived from the stored Scheduled status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStatusFilter {
    /// A stored status kind (Running, Failed, Cancelled, Succeeded)
    Stored(crate::job::JobStatusKind),
    /// Virtual: Scheduled + start_time <= now (ready to run)
    Waiting,
    /// Virtual: Scheduled + start_time > now (future only)
    FutureScheduled,
}

impl std::fmt::Display for QueryStatusFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryStatusFilter::Stored(kind) => write!(f, "{:?}", kind),
            QueryStatusFilter::Waiting => write!(f, "Waiting"),
            QueryStatusFilter::FutureScheduled => write!(f, "FutureScheduled"),
        }
    }
}

fn parse_status_kind(s: &str) -> Option<QueryStatusFilter> {
    use crate::job::JobStatusKind;
    match s {
        "Waiting" | "waiting" => Some(QueryStatusFilter::Waiting),
        "Scheduled" | "scheduled" => Some(QueryStatusFilter::FutureScheduled),
        "Running" | "running" => Some(QueryStatusFilter::Stored(JobStatusKind::Running)),
        "Failed" | "failed" => Some(QueryStatusFilter::Stored(JobStatusKind::Failed)),
        "Cancelled" | "canceled" | "cancelled" => {
            Some(QueryStatusFilter::Stored(JobStatusKind::Cancelled))
        }
        "Succeeded" | "success" | "succeeded" => {
            Some(QueryStatusFilter::Stored(JobStatusKind::Succeeded))
        }
        _ => None,
    }
}

/// The `current_attempt` column of a status record. A Scheduled record
/// without a recorded attempt number is a first attempt, as the listing
/// index places it, so both paths agree on an attempt pin.
fn current_attempt_column(status: &crate::job::JobStatus) -> Option<u32> {
    status
        .current_attempt
        .or((status.kind == crate::job::JobStatusKind::Scheduled).then_some(1))
}

/// Compute the display status kind string for a job status against the
/// query's clock snapshot: Scheduled jobs with start_time <= `now_ms`
/// display as "Waiting".
fn display_status_kind(status: &crate::job::JobStatus, now_ms: i64) -> String {
    if status.kind == crate::job::JobStatusKind::Scheduled
        && scheduled_is_waiting(status.next_attempt_starts_after_ms, now_ms)
    {
        return "Waiting".to_string();
    }
    format!("{:?}", status.kind)
}

/// Get the schema from a set of record batches.
///
/// Convert Arrow RecordBatches directly to MessagePack-encoded rows.
/// Uses streaming serialization to avoid buffering intermediate structures.
pub fn record_batches_to_msgpack(batches: &[RecordBatch]) -> Result<Vec<Vec<u8>>, String> {
    let mut rows = Vec::new();

    for batch in batches {
        let schema = batch.schema();
        let num_rows = batch.num_rows();
        let num_cols = batch.num_columns() as u32;

        for row_idx in 0..num_rows {
            let mut buf = Vec::with_capacity(128); // Pre-allocate reasonable size

            // Write map header with number of columns
            rmp::encode::write_map_len(&mut buf, num_cols)
                .map_err(|e| format!("Failed to write map header: {}", e))?;

            // Write each column as key-value pair directly to buffer
            for col_idx in 0..num_cols as usize {
                let field = schema.field(col_idx);
                let col_name = field.name();
                let array = batch.column(col_idx);

                // Write key (column name)
                rmp::encode::write_str(&mut buf, col_name)
                    .map_err(|e| format!("Failed to write key: {}", e))?;

                // Write value directly based on Arrow type
                write_arrow_value_to_msgpack(&mut buf, array.as_ref(), row_idx)?;
            }

            rows.push(buf);
        }
    }

    Ok(rows)
}

/// Write a single Arrow array value at the given row index directly to MessagePack buffer.
fn write_arrow_value_to_msgpack(
    buf: &mut Vec<u8>,
    array: &dyn Array,
    row_idx: usize,
) -> Result<(), String> {
    use datafusion::arrow::array::{
        BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
        LargeStringArray, TimestampMillisecondArray, UInt16Array, UInt64Array,
    };

    if array.is_null(row_idx) {
        rmp::encode::write_nil(buf).map_err(|e| format!("Failed to write nil: {}", e))?;
        return Ok(());
    }

    // Handle each Arrow type with direct MessagePack encoding
    if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
        rmp::encode::write_str(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write string: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
        rmp::encode::write_str(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write string: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
        rmp::encode::write_sint(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write int64: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Int32Array>() {
        rmp::encode::write_sint(buf, arr.value(row_idx) as i64)
            .map_err(|e| format!("Failed to write int32: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Int16Array>() {
        rmp::encode::write_sint(buf, arr.value(row_idx) as i64)
            .map_err(|e| format!("Failed to write int16: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Int8Array>() {
        rmp::encode::write_sint(buf, arr.value(row_idx) as i64)
            .map_err(|e| format!("Failed to write int8: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<UInt64Array>() {
        rmp::encode::write_uint(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write uint64: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<UInt32Array>() {
        rmp::encode::write_uint(buf, arr.value(row_idx) as u64)
            .map_err(|e| format!("Failed to write uint32: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<UInt16Array>() {
        rmp::encode::write_uint(buf, arr.value(row_idx) as u64)
            .map_err(|e| format!("Failed to write uint16: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<UInt8Array>() {
        rmp::encode::write_uint(buf, arr.value(row_idx) as u64)
            .map_err(|e| format!("Failed to write uint8: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Float64Array>() {
        rmp::encode::write_f64(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write f64: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<Float32Array>() {
        rmp::encode::write_f32(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write f32: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() {
        rmp::encode::write_bool(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write bool: {}", e))?;
        return Ok(());
    }
    if let Some(arr) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        rmp::encode::write_sint(buf, arr.value(row_idx))
            .map_err(|e| format!("Failed to write timestamp: {}", e))?;
        return Ok(());
    }

    // For complex types or unknown types, fall back to string representation
    let formatter = datafusion::arrow::util::display::ArrayFormatter::try_new(
        array,
        &datafusion::arrow::util::display::FormatOptions::default(),
    );
    match formatter {
        Ok(fmt) => {
            rmp::encode::write_str(buf, &fmt.value(row_idx).to_string())
                .map_err(|e| format!("Failed to write formatted value: {}", e))?;
        }
        Err(_) => {
            rmp::encode::write_str(buf, "<unable to format>")
                .map_err(|e| format!("Failed to write fallback: {}", e))?;
        }
    }

    Ok(())
}
