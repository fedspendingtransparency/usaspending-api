DROP VIEW IF EXISTS recipient_profile_delta_view;

-- DEV-16799: award_count is added to each indexed recipient document so the llm recipient lookup can use it as a
-- ranking signal (most-used recipients first). It is a snapshot taken when the index is (re)loaded and is NOT meant
-- to be reported as an authoritative award count by the API.
-- Awards are counted by recipient_hash for child/recipient-level profiles. Parent-level ('P') profiles never appear
-- as an award's own recipient_hash, so their awards are counted via the awards' parent_uei instead.
CREATE VIEW recipient_profile_delta_view AS
SELECT
  rp.id,
  rp.recipient_hash,
  rp.recipient_name,
  rp.uei,
  rp.recipient_level,
  rp.recipient_unique_id AS duns,
  CASE
    WHEN rp.recipient_level = 'P' THEN COALESCE(parent_counts.award_count, 0)
    ELSE COALESCE(recipient_counts.award_count, 0)
  END AS award_count
FROM
  rpt.recipient_profile AS rp
LEFT JOIN (
  SELECT recipient_hash, COUNT(*) AS award_count
  FROM rpt.award_search
  WHERE recipient_hash IS NOT NULL
  GROUP BY recipient_hash
) AS recipient_counts
  ON rp.recipient_hash = recipient_counts.recipient_hash
LEFT JOIN (
  SELECT parent_uei, COUNT(*) AS award_count
  FROM rpt.award_search
  WHERE parent_uei IS NOT NULL
  GROUP BY parent_uei
) AS parent_counts
  ON rp.uei = parent_counts.parent_uei;
