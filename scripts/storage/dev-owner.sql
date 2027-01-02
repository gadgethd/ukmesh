SELECT jsonb_build_object(
  'accounts',(SELECT count(*) FROM core.owner_accounts),
  'nodes',(SELECT count(*) FROM core.owner_account_nodes),
  'logins',(SELECT count(*) FROM core.mqtt_node_logins),
  'sessions',(SELECT count(*) FROM public.owner_sessions),
  'acl_artifacts',(SELECT count(*) FROM core.owner_acl_artifacts),
  'grant_audit',(SELECT count(*) FROM core.owner_grant_audit)
);
