-- version: 2
-- The lifecycle of every case in one upsert row, joined in Flink (not in the app): opened, reviewed (CRITICAL cases),
-- first and final approval or rejection, containment plan, effectiveness outcome, reorder, and supplier 8D draft.
INSERT INTO case_status
WITH reviews AS (
  SELECT case_id, MAX(reviewed_severity) AS reviewed_severity, MAX(reviewed_action) AS reviewed_action,
         MAX(reviewed_at) AS reviewed_at
  FROM case_reviews GROUP BY case_id
),
decisions AS (
  SELECT
    case_id,
    MAX(CASE WHEN decision = 'FIRST_APPROVAL' THEN engineer END) AS first_approver,
    MAX(CASE WHEN decision = 'APPROVED' THEN COALESCE(approvers, engineer) END) AS approved_by,
    MAX(CASE WHEN decision = 'REJECTED' THEN engineer END) AS rejected_by,
    MAX(decided_at) AS decided_at
  FROM case_decisions GROUP BY case_id
),
plans AS (
  SELECT case_id, MAX(containment_action) AS containment_action, MAX(parts_reserved) AS parts_reserved,
         MAX(decided_by) AS plan_decided_by, MAX(CAST(planned_at AS TIMESTAMP_LTZ(3))) AS planned_at
  FROM containment_actions GROUP BY case_id
),
outcomes AS (
  SELECT case_id, MAX(outcome) AS outcome, MAX(rate_after_per_1000) AS rate_after_per_1000,
         MAX(checked_at) AS checked_at
  FROM case_outcomes GROUP BY case_id
),
reorders AS (
  SELECT case_id, MAX(decision) AS reorder_decision, MAX(order_quantity) AS order_quantity
  FROM reorder_decisions GROUP BY case_id
),
reports AS (
  SELECT case_id, MAX(report_title) AS supplier_8d_title FROM supplier_8d_reports GROUP BY case_id
)
SELECT
  q.case_id AS `key`,
  q.case_id,
  q.cohort_id,
  q.powertrain,
  q.severity,
  q.proposed_action,
  q.decided_by AS triage_decided_by,
  r.reviewed_severity,
  r.reviewed_action,
  d.first_approver,
  d.approved_by,
  d.rejected_by,
  p.containment_action,
  p.parts_reserved,
  p.plan_decided_by,
  o.outcome,
  o.rate_after_per_1000,
  ro.reorder_decision,
  ro.order_quantity,
  s.supplier_8d_title,
  CASE
    WHEN o.outcome IS NOT NULL THEN o.outcome
    WHEN p.case_id IS NOT NULL THEN 'CONTAINMENT_PLANNED'
    WHEN d.rejected_by IS NOT NULL THEN 'REJECTED'
    WHEN d.approved_by IS NOT NULL THEN 'APPROVED_PLANNING'
    WHEN d.first_approver IS NOT NULL THEN 'AWAITING_SECOND_APPROVAL'
    WHEN q.severity = 'CRITICAL' AND r.case_id IS NULL THEN 'AWAITING_REVIEW'
    ELSE 'AWAITING_APPROVAL'
  END AS status,
  q.opened_at,
  r.reviewed_at,
  d.decided_at,
  p.planned_at,
  o.checked_at,
  GREATEST(q.opened_at, COALESCE(r.reviewed_at, q.opened_at), COALESCE(d.decided_at, q.opened_at),
           COALESCE(p.planned_at, q.opened_at), COALESCE(o.checked_at, q.opened_at)) AS updated_at
FROM quality_cases q
LEFT JOIN reviews r ON r.case_id = q.case_id
LEFT JOIN decisions d ON d.case_id = q.case_id
LEFT JOIN plans p ON p.case_id = q.case_id
LEFT JOIN outcomes o ON o.case_id = q.case_id
LEFT JOIN reorders ro ON ro.case_id = q.case_id
LEFT JOIN reports s ON s.case_id = q.case_id;
