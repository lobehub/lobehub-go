-- name: OpenReviews :many
INSERT INTO agent_interventions (id, operation_id, tool_call_id, user_id, workspace_id, source,
  interaction_kind, surface, system_action_eligibility, approval_mode, batch_id, activity_key,
  step_index, item_index, item_count, sealed, request_revision_hash, allowed_actions,
  review_token_hash, review_context, sanitized_request, deadline)
SELECT r.id, @operation_id, r.tool_call_id, @user_id, sqlc.narg(workspace_id), 'go-v1',
  'tool_approval', 'binary', 'review_only', r.approval_mode, r.message_id, r.id::text,
  r.step_index, 0, 1, true, r.revision, '["approve","reject_continue"]',
  r.token, '{"title":"Tool approval"}', jsonb_build_object('apiName', r.api_name), r.deadline
FROM jsonb_to_recordset(@rows::jsonb) AS r(id uuid, tool_call_id text, approval_mode text,
  message_id text, step_index int, revision text, token text, api_name text, deadline timestamptz)
ON CONFLICT (id) DO NOTHING
RETURNING batch_id;

-- name: ResolveReview :exec
UPDATE agent_interventions SET
  status = 'resolved', resolution_id = @resolution_id, version = version + 1,
  resolving_at = now(), published_at = now(), resolved_at = now(), updated_at = now()
WHERE id = @id AND operation_id = @operation_id AND source = 'go-v1' AND status = 'pending';

-- name: OpenResolution :execrows
-- Only a request that still waits gets a resolution.
INSERT INTO agent_intervention_resolutions (id, resolution_request_id, operation_id, batch_id, source,
  user_id, workspace_id, actor_id, scope, selected_intervention_ids, expected_versions,
  expected_request_revision_hashes, expected_item_count, status, published_at, action)
SELECT @id, @id, i.operation_id, i.batch_id, 'go-v1', i.user_id, i.workspace_id, @actor_id, 'single',
  jsonb_build_array(i.id::text), jsonb_build_object(i.id::text, i.version),
  jsonb_build_object(i.id::text, i.request_revision_hash), 1, 'published', now(), @action
FROM agent_interventions i
WHERE i.id = @review_id AND i.operation_id = @operation_id AND i.source = 'go-v1' AND i.status = 'pending'
ON CONFLICT (id) DO NOTHING;

-- name: CloseReviews :exec
UPDATE agent_interventions SET
  status = @status, version = version + 1, resolved_at = now(), updated_at = now()
WHERE operation_id = @operation_id AND source = 'go-v1' AND status = 'pending';
