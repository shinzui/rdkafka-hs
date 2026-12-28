let AgentPlans =
      https://raw.githubusercontent.com/shinzui/mori-schema/b8e715402b0f2174763590946d4573d32d292ca0/extensions/agent-plans/package.dhall
        sha256:0b567808087da1924fb121df044c9432f676bb81305d5373809e3182d054943b

in  AgentPlans.AgentPlansCatalog::{
    , plans =
      [ AgentPlans.ExposedPlan::{
        , kind = AgentPlans.PlanKind.ExecPlan
        , file = "docs/plans/24-send-offsets-for-multiple-partitions-in-one-transaction-call.md"
        , status = AgentPlans.PlanStatus.NotStarted
        }
      , AgentPlans.ExposedPlan::{
        , kind = AgentPlans.PlanKind.ExecPlan
        , file = "docs/plans/25-make-consumer-destruction-safe-during-record-polls.md"
        , status = AgentPlans.PlanStatus.NotStarted
        }
      , AgentPlans.ExposedPlan::{
        , kind = AgentPlans.PlanKind.ExecPlan
        , file = "docs/plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md"
        , status = AgentPlans.PlanStatus.NotStarted
        }
      , AgentPlans.ExposedPlan::{
        , kind = AgentPlans.PlanKind.ExecPlan
        , file = "docs/plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md"
        , status = AgentPlans.PlanStatus.NotStarted
        }
      ]
    }
