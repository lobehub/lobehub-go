-- What a worker may do in LobeHub's database. Create the role first, then run
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f internal/store/grants.sql
-- as the owner of the tables. Replace lobehub_loop if the role has another
-- name. Billing and approval records stay out of reach: LobeHub writes those.

GRANT SELECT, INSERT, UPDATE ON messages, message_plugins, messages_files TO lobehub_loop;
-- A placeholder that never got a reply, and summaries that were replaced.
GRANT DELETE ON messages TO lobehub_loop;
GRANT SELECT, INSERT, UPDATE, DELETE ON message_groups TO lobehub_loop;
GRANT SELECT, UPDATE ON agent_operations, topics, threads TO lobehub_loop;

-- Refreshed OAuth tokens go back to the provider they came from.
GRANT SELECT (_id, key_vaults), UPDATE (key_vaults, updated_at) ON ai_providers TO lobehub_loop;

-- Who may use a conversation, its agent and its device.
GRANT SELECT ON
  agent_shares, agents, chat_groups, chat_groups_agents, devices, files,
  rbac_permissions, rbac_role_permissions, rbac_roles, rbac_user_roles,
  resource_permissions, workspace_members, workspaces
TO lobehub_loop;
