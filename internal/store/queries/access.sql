-- name: ReadAccess :one
-- What decides whether the people of a turn may still use it.
SELECT
  EXISTS (
    SELECT 1 FROM topics t JOIN agents a ON a.id = @agent_id
    WHERE t.id = @topic_id
      AND t.is_deleted IS NOT TRUE AND a.is_deleted IS NOT TRUE
      -- A sub-agent works in the topic of another agent, and a group has several.
      AND (@child::boolean OR t.agent_id = a.id OR t.group_id IS NOT NULL)
      AND (sqlc.narg(visitor_id)::text IS NULL OR t.sender_id = sqlc.narg(visitor_id))
      AND CASE WHEN sqlc.narg(workspace_id)::text IS NULL
        THEN t.workspace_id IS NULL AND a.workspace_id IS NULL AND t.user_id = @user_id AND a.user_id = @user_id
        ELSE t.workspace_id = sqlc.narg(workspace_id) AND a.workspace_id = sqlc.narg(workspace_id) END
  ) AS conversation,
  (sqlc.narg(thread_id)::text IS NULL OR EXISTS (
    SELECT 1 FROM threads h
    WHERE h.id = sqlc.narg(thread_id) AND h.topic_id = @topic_id AND h.is_deleted IS NOT TRUE
      AND CASE WHEN sqlc.narg(workspace_id)::text IS NULL
        THEN h.workspace_id IS NULL AND h.user_id = @user_id
        ELSE h.workspace_id = sqlc.narg(workspace_id) END
  ))::boolean AS thread,
  (sqlc.narg(share_id)::text IS NULL OR EXISTS (
    SELECT 1 FROM agent_shares s
    WHERE s.id::text = sqlc.narg(share_id) AND s.agent_id = @agent_id AND s.visibility = 'link'
  ))::boolean AS share;

-- name: ReadWorkspaceAccess :many
-- The agents and groups a turn uses in a workspace, with what decides whether
-- a member may use each of them.
WITH member AS (
  SELECT m.role FROM workspace_members m
  WHERE m.workspace_id = @workspace_id AND m.user_id = @user_id AND m.deleted_at IS NULL
), codes AS (
  -- Grants of the whole deployment. Those of a workspace follow from the role.
  SELECT p.code FROM rbac_user_roles u
  JOIN rbac_roles r ON r.id = u.role_id AND r.is_active
  JOIN rbac_role_permissions rp ON rp.role_id = r.id
  JOIN rbac_permissions p ON p.id = rp.permission_id AND p.is_active
  WHERE u.user_id = @user_id AND u.workspace_id IS NULL AND (u.expires_at IS NULL OR u.expires_at > now())
    AND p.code IN ('ai_model:invoke:all', 'ai_model:invoke:owner', 'agent:update:all')
), agent AS (
  SELECT @agent_id::text AS id
  -- A sub-agent also needs the agent whose topic it works in.
  UNION SELECT t.agent_id FROM topics t WHERE @child::boolean AND t.id = @topic_id AND t.agent_id IS NOT NULL
), used AS (
  SELECT 'agent' AS type, agent.id FROM agent
  UNION SELECT 'agentGroup', sqlc.narg(group_id)::text WHERE sqlc.narg(group_id)::text IS NOT NULL
  UNION SELECT 'agentGroup', g.chat_group_id FROM chat_groups_agents g
    JOIN agent ON agent.id = g.agent_id JOIN agents a ON a.id = g.agent_id
    WHERE g.workspace_id = @workspace_id AND a.virtual AND a.is_deleted IS NOT TRUE
)
SELECT used.type::text AS type, used.id::text AS id,
  coalesce(coalesce(a.workspace_id, g.workspace_id) = @workspace_id
    AND (coalesce(a.visibility, g.visibility) <> 'private' OR coalesce(a.user_id, g.user_id) = @user_id), false)::boolean AS visible,
  coalesce(coalesce(a.user_id, g.user_id) = @user_id, false)::boolean AS creator,
  coalesce((SELECT role FROM member), '')::text AS role,
  ARRAY(SELECT code FROM codes)::text[] AS codes,
  coalesce((SELECT p.access_level FROM resource_permissions p
    WHERE p.workspace_id = @workspace_id AND p.resource_type = used.type AND p.resource_id = used.id AND p.user_id IS NULL LIMIT 1), '')::text AS level,
  coalesce((SELECT p.access_level FROM resource_permissions p
    WHERE p.workspace_id = @workspace_id AND p.resource_type = used.type AND p.resource_id = used.id AND p.user_id = @user_id LIMIT 1), '')::text AS granted
FROM used
LEFT JOIN agents a ON used.type = 'agent' AND a.id = used.id AND a.is_deleted IS NOT TRUE
LEFT JOIN chat_groups g ON used.type = 'agentGroup' AND g.id = used.id AND g.is_deleted IS NOT TRUE;

-- name: ReadDevice :one
-- Who enrolled a device that a user can see. Their own comes first.
SELECT user_id, workspace_id FROM devices
WHERE device_id = @device_id
  AND (user_id = @user_id AND workspace_id IS NULL
    OR workspace_id = sqlc.narg(workspace_id) AND (visibility <> 'private' OR user_id = @user_id))
ORDER BY workspace_id IS NOT NULL, user_id <> @user_id
LIMIT 1;
