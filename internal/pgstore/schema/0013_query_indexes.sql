-- Indexes for statements whose filters and orders no earlier index carries:
-- usage retention, the repository-monitor and security lists, and the
-- gateway's claim, poll and message lookup. No table changes.

-- Usage retention deletes by age across every namespace, which the
-- namespace-leading time indexes cannot serve.
CREATE INDEX usage_work_requests_retention ON usage_work_requests (started_at);
CREATE INDEX usage_tasks_retention ON usage_tasks (started_at);
CREATE INDEX usage_observations_retention ON usage_observations (observed_at);

-- A monitor's records are found by the item, run, pull request, issue or
-- Task a reconcile is working on. An item has few records of a kind, so
-- these indexes carry no order. Each leads with the monitor, so removing a
-- monitor finds the records it owns by it as well.
CREATE INDEX monitor_events_item ON monitor_events (monitor_namespace, monitor_name, item_kind, item_number);
CREATE INDEX monitor_events_run ON monitor_events (monitor_namespace, monitor_name, run_id);
CREATE INDEX review_records_item ON review_records (monitor_namespace, monitor_name, kind, number);
CREATE INDEX action_records_item ON action_records (monitor_namespace, monitor_name, kind, number);
CREATE INDEX command_events_item ON command_events (monitor_namespace, monitor_name, kind, number);
CREATE INDEX github_mutation_records_target ON github_mutation_records
	(monitor_namespace, monitor_name, operation, target_kind, target_number);
CREATE INDEX review_publish_records_item ON review_publish_records
	(monitor_namespace, monitor_name, item_kind, item_number);
CREATE INDEX review_publish_records_review ON review_publish_records
	(monitor_namespace, monitor_name, review_record_id);
CREATE INDEX repair_jobs_pr ON repair_jobs (monitor_namespace, monitor_name, pr_number);
CREATE INDEX implementation_jobs_issue ON implementation_jobs (monitor_namespace, monitor_name, issue_number);
CREATE INDEX implementation_jobs_task ON implementation_jobs (monitor_namespace, monitor_name, task_name);

-- Work actions are found by their dedupe key whatever their status, which
-- the index of active dedupe keys does not cover.
CREATE INDEX work_actions_dedupe_key ON work_actions (monitor_namespace, monitor_name, dedupe_key);

-- A monitor has many records of one status or phase, and many items, so
-- these lists are read newest first from the index: a monitor's items,
-- whole or one kind at a time, its runs of a phase, its command events of
-- a status, and the work actions of a status across a namespace's monitors.
CREATE INDEX monitor_items_monitor ON monitor_items (monitor_namespace, monitor_name, updated_at DESC, item_key, kind);
CREATE INDEX monitor_runs_phase ON monitor_runs (monitor_namespace, monitor_name, phase, started_at DESC, id DESC);
CREATE INDEX command_events_status ON command_events
	(monitor_namespace, monitor_name, status, created_at DESC, id DESC);
CREATE INDEX work_actions_status ON work_actions (monitor_namespace, status, updated_at DESC, id DESC);

-- A RepositoryScan's review slices and dropped findings are listed newest
-- first without a status, run or layer.
CREATE INDEX security_review_slices_page ON security_review_slices
	(namespace, repository_scan, updated_at DESC, id DESC);
CREATE INDEX security_dropped_findings_page ON security_dropped_findings
	(namespace, repository_scan, created_at DESC, id DESC);

-- The findings that are not duplicates are counted and listed by state.
-- The severity is carried so that the counts are read from the index alone.
CREATE INDEX security_findings_state ON security_findings
	(namespace, repository_scan, state, updated_at DESC, id DESC) INCLUDE (severity)
	WHERE duplicate_of = '';

-- The recommended findings are listed in the order of their severity,
-- validation and confidence ranks. The expressions and the predicate are
-- those of the list statement, which must keep them to use the index.
CREATE INDEX security_findings_recommended ON security_findings (
		namespace, repository_scan,
		(CASE severity WHEN 'critical' THEN 4 WHEN 'high' THEN 3 WHEN 'medium' THEN 2 WHEN 'low' THEN 1 ELSE 0 END) DESC,
		(CASE validation_status WHEN 'validated' THEN 3 WHEN 'unvalidated' THEN 2 WHEN 'skipped' THEN 1 ELSE 0 END) DESC,
		(CASE confidence WHEN 'high' THEN 3 WHEN 'medium' THEN 2 WHEN 'low' THEN 1 ELSE 0 END) DESC,
		updated_at DESC, id DESC)
	WHERE duplicate_of = '' AND validation_status <> 'failed'
		AND state NOT IN ('dismissed', 'suppressed', 'false_positive', 'fixed', 'resolved');

-- A finding's duplicates are found by the finding they duplicate, in any
-- RepositoryScan of the namespace.
CREATE INDEX security_findings_canonical ON security_findings (namespace, duplicate_of) WHERE duplicate_of <> '';

-- The findings of a file are found by the start of its path. A path has no
-- length limit, so the index carries a bounded prefix, and a statement
-- compares the same prefix alongside the whole path to use it.
CREATE INDEX security_findings_file ON security_findings (namespace, repository_scan, left(file_path, 256));

-- A gateway event's retained user message is found by its message ID among
-- the messages gateway events wrote.
CREATE INDEX session_messages_gateway_event ON session_messages (namespace, message_id)
	WHERE source_type = 'gateway-event';

-- A claim takes the first claimable event in arrival order. The next
-- attempt time is carried so that events not yet due are passed over in the
-- index.
CREATE INDEX gateway_events_claimable ON gateway_events (received_at, id, next_attempt_at)
	WHERE state IN ('Queued', 'Dispatching');

-- Events without a delivery are listed by state in expiry order: the
-- expired ones still owed a reply are few among all the expired.
CREATE INDEX gateway_events_undelivered ON gateway_events (state, expires_at, received_at, id)
	WHERE delivery_id = '';
