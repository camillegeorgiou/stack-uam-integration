# Elastic Stack User Activity Monitoring

The Elastic Stack User Activity Monitoring (Stack UAM) integration turns the audit logs of Kibana and Elasticsearch into user activity datasets and dashboards:

- Who is active in Kibana, from where, in which spaces, and when.
- What they do, for every family of [Kibana audit events](https://www.elastic.co/docs/reference/kibana/kibana-audit-events): saved objects (dashboards, data views, visualizations, ...), alerting rules and connectors, cases, machine learning jobs, spaces, workflows, service accounts, logins and logouts.
- Which actions were denied (authorization failures) and which logins failed.
- Which Elasticsearch indices are searched, by whom, through which Kibana application and over which time windows, and how slow those searches are.
- How Kibana activity maps to Elasticsearch load: every Kibana request is correlated with the Elasticsearch searches it triggered, so a dashboard, by name, can be tied to the indices and the query time windows it hits.

The integration does not collect anything itself. It installs Elasticsearch transforms and ingest pipelines that read the audit and slow log data streams collected by the [Kibana](https://docs.elastic.co/integrations/kibana) and [Elasticsearch](https://docs.elastic.co/integrations/elasticsearch) integrations (or by Elastic Cloud Hosted log shipping) and writes the derived `logs-stack_uam.*` datasets, plus dashboards built on them.

## Architecture

![Stack UAM architecture: monitored cluster, collection, source data streams, two stages of transforms, dashboards](../img/architecture.png)

What happens, from a click in Kibana to a number on a dashboard:

1. **The stack audits itself.** With audit logging on, Kibana writes one JSON event per user action (login, logout, opening a dashboard, saving a visualization, running a rule) with the user, the space, the saved object (type, id, name) and a `trace.id`. When that action makes Kibana call Elasticsearch, Kibana sets an `X-Opaque-Id` header whose first segment is that same `trace.id`. Elasticsearch, with `authentication_success` and `emit_request_body` enabled, logs every request with the user, the URL, the body and the opaque id; with the slow log on, every shard-level search is logged too, with the user and opaque id when `include.user` is set.
2. **Logs are shipped.** The Kibana and Elasticsearch integrations on an Elastic Agent, or Elastic Cloud Hosted *Logs and metrics* shipping, land the three logs in `logs-kibana.audit-*`, `logs-elasticsearch.audit-*` and `logs-elasticsearch.slowlog-*` on the monitoring cluster. Nothing in this package collects anything.
3. **Stage 1 transforms normalise.** Three continuous transforms (`kibana_activity`, `search_requests`, `slow_searches`) copy each source event one to one into a plain index, every minute, five minutes behind event time to allow for ingestion lag. Each copy goes through a versioned ingest pipeline that does the real work: classifying the Kibana event (domain, operation, resource, actor type, denied, failed login), or parsing the Elasticsearch request URL and body to extract the indices, the query shape and fields, the time window and how far back it reaches, the origin (a person in Kibana, Kibana background work, a direct API client) and the Kibana application and saved object from the opaque id. Kibana housekeeping against hidden indices is dropped; request bodies are kept only for people and API clients. The transforms enforce retention themselves (90 days for Kibana activity, 30 for search data) because the destinations are plain indices, not data streams.
4. **Stage 2 transforms correlate.** Two minutes behind stage 1, `requests` pivots `kibana_activity` and `search_requests` on the request id into one record per Kibana request: user, dashboard, how many Elasticsearch searches it fanned out to, which indices, the widest time window, the duration, anything denied. `kibana_resources` keeps the latest title, type and space per saved object id, and `node_tiers` (from Stack Monitoring, optional) maps node ids to data tiers; both are lookup indices joined at query time with ES|QL `LOOKUP JOIN`, so names and tiers are always current without reprocessing.
5. **Dashboards and machine learning read the result.** Seven dashboards, every panel an ES|QL query over the Stack UAM indices only, never over the raw audit logs, linked by a navigation panel and filtered by a shared *Deployment* control. The optional machine learning module adds anomaly detection on activity and search volumes.

An action in Kibana appears in `kibana_activity` and `search_requests` about 5 to 6 minutes later, in `requests` about 7 to 8 minutes later, and on the dashboards at their next refresh. Fleet installs and upgrades all of it (pipelines, templates, transforms, dashboards, machine learning module) as one package.

## How it works

Kibana writes one audit event per action with `event.category`, `event.type`, `event.action` and `event.outcome`, and, since Kibana 8.18 / 9.0, the **name of the saved object** (`kibana.saved_object.name`) next to its type and id. Every event also carries `trace.id`, the id of the Kibana request.

While serving that request, Kibana calls Elasticsearch with an `X-Opaque-Id` header of the form `<request id>;kibana:<type>:<application>:<saved object id>[;<child>]`. The Elasticsearch audit log records this header for every request, and the search slow log records it when `index.search.slowlog.include.user` is enabled.

The integration uses these two facts:

1. `kibana_activity` normalises every Kibana audit event (domain, operation, resource type / id / name, denied flag) and keeps `trace.id` as `stack_uam.request_id`.
2. `search_requests` and `slow_searches` parse the `X-Opaque-Id` of Elasticsearch search requests into the same `stack_uam.request_id`, the Kibana application and the saved object id, and extract the searched indices and the time window of the query.
3. `requests` joins both sides on `stack_uam.request_id` and produces one document per Kibana request: user, Kibana resources (by name), actions, and the Elasticsearch searches, indices and time windows that resulted.
4. `kibana_resources` keeps a directory of saved object ids and their latest name, as an ES|QL lookup index. The dashboards join it to the saved object id carried by the `X-Opaque-Id` of every Elasticsearch search, so a search, a query shape or a slow search can be attributed to a dashboard or visualization by name even when the Kibana audit event of that particular request was not collected.
5. `node_tiers` keeps a directory of Elasticsearch nodes and their data tier (from Stack Monitoring node statistics), as an ES|QL lookup index joined to the slow log to tell which tier a shard hit was served from.

### Correlation keys

| Where | Field | Example |
| --- | --- | --- |
| Kibana audit event | `trace.id` | `3f2a9c1e-...` |
| Elasticsearch audit event | `elasticsearch.audit.opaque_id` (from `X-Opaque-Id`) | `3f2a9c1e-...;kibana:application:dashboards:7adfa750-4c81-11e8-b3d7-01146121b73d;lens:lens:cfc1a8b0-...` |
| Search slow log | `elasticsearch.slowlog.opaque_id` (with `include.user`) | same as above |

Both sides become `stack_uam.request_id` (the request level join used by `requests`), and the saved object id of the opaque id becomes `kibana.saved_object.id` on the Elasticsearch side (the resource level join used with `kibana_resources`). `transaction.id` of the Kibana audit event is not used: it identifies the Kibana HTTP transaction for APM and is not propagated to Elasticsearch.

### Several clusters

One installation can monitor several deployments or clusters. Every record carries `stack_uam.deployment`, the name shown on the dashboards and in the *Deployment* control, taken from the first of these that is present on the source event:

1. A `stack_uam.deployment` already set on the source event. This is how self-managed clusters are named: see *Name the deployment* under setup step 2.
2. The deployment name written by Elastic Cloud Hosted log shipping: `deployment.name` on Elasticsearch events, `service.name` on Kibana events. Nothing needs configuring there; two deployments with the same name would be merged, rename one or use 1.
3. `service.id`, the deployment id on Elastic Cloud Hosted (older shipper versions do not write the name on every event, so a few records of a deployment can appear under its id).
4. The Elasticsearch cluster uuid (`elasticsearch.cluster.uuid`, present on the audit log and the slow log; the cluster name is only on the slow log).
5. The host the logs were collected from (`host.name`). Kibana audit events carry no cluster identity, so without 1 to 3 they fall back to this, which is the Elastic Agent host.

`stack_uam.deployment_id` keeps the id (`service.id`, else the cluster uuid) alongside the name.

Without 1 or 2, Kibana side records and Elasticsearch side records of the same cluster therefore carry different deployment values and the *Deployment* control shows the cluster twice. Elasticsearch side records also carry `stack_uam.cluster.uuid` and `stack_uam.cluster.name`. Request ids and saved object ids are UUIDs, so correlation does not mix deployments.

### Data volume and retention

The destination indices are plain indices written by the transforms (not data streams), so ILM and data stream lifecycle do not apply to them and `index.mode: logsdb` cannot be used. Volume is controlled by the integration itself:

- Each transform has a `retention_policy` that deletes documents older than 90 days (`kibana_activity`, `requests`) or 30 days (`search_requests`, `slow_searches`). Change it with `POST _transform/<transform id>/_update {"retention_policy": {"time": {"field": "@timestamp", "max_age": "14d"}}}`.
- Request bodies are the bulk of the data (about 2 KB of a 2.5 KB record). They are analysed in full, then stored truncated to 2,048 characters (`stack_uam.search.query_truncated`, `stack_uam.search.query_length` tell you when that happened), and only for searches made by people in Kibana and by direct API clients: bodies of Kibana background work (`stack_uam.origination: kibana_task`, i.e. alerting rules, Fleet, telemetry) are dropped after analysis and the record carries `stack_uam.search.query_dropped: true`. The query shape, the field lists and every other analysis field are kept in all cases. To keep or drop more, change `params.keep_body_for` of the `script_body_storage_policy` processor in the `search_requests` ingest pipeline (`["kibana", "api", "kibana_task"]` keeps everything, `[]` stores no body); the pipeline is reset on package upgrade.
- Destination indices use `best_compression`, a 30 second refresh interval and explicit mappings only (`dynamic: false`). The index templates of `search_requests` and `slow_searches` ask for three primary shards (`number_of_routing_shards: 30`, so they can be split to 6, 10, 15 or 30 with the split API), but Fleet and the transforms both create destination indices with one shard whatever the template says, so the three shards only take effect when you create the index yourself as described under *Sizing*. One shard is fine up to tens of millions of records.
- Kibana's own housekeeping is dropped. The task manager, the alerting framework and the saved object repository search hidden system indices (`.kibana_*`, `.kibana_task_manager`, `.internal.alerts-*`) thousands of times per hour; on a quiet deployment this was 95% of all audited search requests. `search_requests` ignores requests whose URL targets a dot-prefixed index and index-less `/_search` calls made by the `elastic/kibana` service account (saved object reads through a point in time), as well as `DELETE` calls on search endpoints (closing a point in time or a scroll). Searches that an alerting rule runs against your data are kept, because they run as the rule owner, not as the service account.
- The source side is the larger cost: keep the audit data streams on a sensible ILM policy and use the `ignore_filters` in the setup section so that Kibana and Elasticsearch do not log events the integration drops anyway.

As a rule of thumb, with request bodies truncated, a search request record is 1 to 2 KB with a body and about 0.5 KB without, a slow log record about 0.4 KB and a Kibana activity record about 1 KB, before compression.

### Sizing

The integration copies every audited search into `search_requests` and every slow log line into `slow_searches`, so their size follows the search rate of the monitored clusters; the Kibana side (people clicking) is small. Orders of magnitude for `search_requests` with the default body policy (bodies kept for people and API clients, dropped for automation) and 30 day retention:

| Audited searches | Records in 30 days | `search_requests` size | Fits the defaults? |
|---|---|---|---|
| 1 / s | 2.6 M | about 3 GB | yes |
| 10 / s | 26 M | about 30 GB | yes |
| 100 / s | 260 M | about 300 GB | shorten retention or split shards |

Where the limits are, and what to do about them:

- **Shard size.** Keep each shard under about 50 GB, roughly 25 million search request records. The destination indices are created with one shard (see *Data volume and retention*), so beyond that shorten the `retention_policy` (above) or rebuild the index with more shards: stop the transform, delete `logs-stack_uam.search_requests-1`, create it again with `PUT logs-stack_uam.search_requests-1` and an empty body (takes the template's three shards) or a `number_of_shards` of your choice, then `POST _transform/<id>/_reset` and `_start`; the transform backfills the last 7 days. Do not let Fleet or the transform create the index: both always use one shard, whatever the template says.
- **Transform throughput.** Each transform runs on one node, every minute, and the `search_requests` pipeline parses every request body in Painless. Expect a few thousand records per second per transform. A sustained audited search rate in the hundreds per second shows up as the transform lagging (its checkpoint falls behind `now - 5m`); it catches up, but the dashboards drift. Give the monitoring cluster a dedicated transform node, raise `max_page_search_size` with `_update`, or turn `emit_request_body` off on the monitored cluster when query analysis is not needed there.
- **Requests fan-out.** The `requests` pivot keeps at most 2,000 events per request id in memory for the detail (resources, indices, endpoints); counts, the widest time window and the end time are exact for any size.
- **Dashboards.** Every panel is an ES|QL query over the whole retention window of its dataset and each dashboard runs 35 to 50 of them when it opens. On hundreds of millions of records that is seconds per panel; shorter retention is the lever that helps the dashboards most.
- **Source side.** The audit data streams on the monitoring cluster are two to five times larger than the Stack UAM datasets, because bodies are not truncated there. Keep them on a short ILM policy and use the `ignore_filters` from the setup section.

### Adding a cluster

Nothing changes on the Stack UAM side. Enable audit logging (and optionally the slow log and Stack Monitoring) on the new cluster as in setup steps 1 and 3, ship its logs to the monitoring deployment as in step 2, and it appears in the *Deployment* control of every dashboard as its events arrive. Correlation keys (request ids, saved object ids, node ids) are UUIDs, so clusters do not mix.

One thing to watch: the transforms are continuous and keyed on event time with a 5 minute delay. If the new cluster ships a backlog of older logs (audit logging was on for days before shipping started), events older than the transforms' last checkpoint are skipped and the new cluster appears with a gap. To include them, reset the three source transforms (`POST _transform/<id>/_reset` after `_stop`, then `_start`); they backfill the last 7 days for every cluster.

## Requirements

- A Platinum or Enterprise subscription (audit logging and transforms are licensed features).
- Kibana 9.1 or later (the dashboards use collapsible sections). Saved object names in audit events need Kibana 8.18 / 9.0 or later on the monitored cluster; with older monitored clusters `stack_uam.resource.title` falls back to the saved object id.
- Kibana audit logs in `logs-kibana.audit-*` and Elasticsearch audit logs in `logs-elasticsearch.audit-*` (Kibana and Elasticsearch integrations), or `elastic-cloud-logs-*` (Elastic Cloud Hosted *Logs and metrics* shipping to a monitoring deployment).
- Optional: Elasticsearch search slow logs in `logs-elasticsearch.slowlog-*` (or `elastic-cloud-logs-*`).
- The user installing the integration needs the `manage_transform` cluster privilege and read access to the source data streams. The transforms run with the privileges of that user.

## Setup

### 1. Enable audit logging

Enable audit logging on every Kibana instance and every Elasticsearch node of the cluster to monitor (restart required for static settings). On Elastic Cloud Hosted, add the same settings as user settings overrides on the deployment.

`kibana.yml`:

```yaml
xpack.security.audit.enabled: true
xpack.security.audit.ignore_filters:
  - categories: [web]
  - actions: [saved_object_open_point_in_time, saved_object_close_point_in_time, saved_object_find, space_find]
```

The `web` category (one `http_request` event per HTTP call) and the bulk read helpers are ignored because they do not describe a user acting on a resource; the integration drops them anyway, filtering them at the source saves volume.

On self-managed Kibana also add an appender, otherwise the audit events go to Kibana's regular log and the Kibana integration cannot pick them up. The Kibana integration's *Audit logs* input reads `/var/log/kibana/*_audit.json` by default; write to that path, or change the path in the integration policy:

```yaml
xpack.security.audit.appender:
  type: rolling-file
  fileName: /var/log/kibana/kibana_audit.json
  layout:
    type: json
  policy:
    type: time-interval
    interval: 24h
  strategy:
    type: numeric
    max: 10
```

On Elastic Cloud Hosted no appender is needed; the audit events are shipped as part of *Logs and metrics*.

`elasticsearch.yml` (needed for the search activity and the Kibana to Elasticsearch mapping):

```yaml
xpack.security.audit.enabled: true
xpack.security.audit.logfile.events.include: authentication_success
xpack.security.audit.logfile.events.emit_request_body: true
xpack.security.audit.logfile.events.ignore_filters.system.users: ["*_system", "found-internal-*", "_xpack_security", "_xpack", "elastic/fleet-server", "_async_search", "found-internal-admin-proxy"]
xpack.security.audit.logfile.events.ignore_filters.realm.realms: ["_es_api_key"]
xpack.security.audit.logfile.events.ignore_filters.internal_system.indices: ["*ml-inference-native-*", "*monitoring-es-*"]
```

`emit_request_body: true` is what allows the integration to extract the indices, the query and the time window of each search. The `events.*` settings are dynamic and can be adjusted with `PUT _cluster/settings`. `events.include` is written as text rather than a YAML list because the Elastic Cloud user settings validator only accepts text for it (`has to be text`); Elasticsearch reads list settings from a comma-separated string, so `"authentication_success,access_denied"` is the form for several values.

### 2. Collect the logs

Either install the **Kibana** integration (*Audit logs* input) and the **Elasticsearch** integration (*Audit logs* and optionally *Search slow logs* inputs) with Elastic Agent on the hosts running the stack, or, on Elastic Cloud Hosted, enable *Logs and metrics* shipping to a monitoring deployment and install this integration there.

Self-managed notes:

- Elasticsearch writes `<cluster name>_audit.json` and `<cluster name>_index_search_slowlog.json` to `path.logs` (`/var/log/elasticsearch` on packages, `/usr/share/elasticsearch/logs` in the Docker image); the Elasticsearch integration's default paths match. The Docker image logs to the console by default, so there either mount a `log4j2.properties` with file appenders or collect the container logs and route them to the two data streams.
- Only the Kibana and Elasticsearch integration pipelines are required; the metrics inputs of both integrations can stay disabled.
- **Name the deployment.** Self-managed logs carry no `service.id`, so without help the Kibana side of a cluster is identified by the Agent host and the Elasticsearch side by the cluster uuid (see *Several clusters*). Set `stack_uam.deployment` yourself in the `@custom` pipelines that Fleet calls at the end of the integration pipelines, once per monitored cluster or per Agent policy:

  ```json
  PUT _ingest/pipeline/logs-kibana.audit@custom
  { "processors": [ { "set": { "field": "stack_uam.deployment", "value": "prod-eu", "override": false } } ] }

  PUT _ingest/pipeline/logs-elasticsearch.audit@custom
  { "processors": [ { "set": { "field": "stack_uam.deployment", "value": "prod-eu", "override": false } } ] }

  PUT _ingest/pipeline/logs-elasticsearch.slowlog@custom
  { "processors": [ { "set": { "field": "stack_uam.deployment", "value": "prod-eu", "override": false } } ] }
  ```

  With several clusters shipping to the same monitoring cluster, make the `set` conditional (`"if": "ctx.elasticsearch?.cluster?.uuid == '...'"` on the Elasticsearch side, `"if": "ctx.host?.name == '...'"` or a tag added in the Agent policy on the Kibana side), or add the field with an `add_fields` processor in each Agent policy instead. The integration keeps a value that is already present and only derives one when none is.

### 3. (Optional) Enable search slow logs

```json
PUT my-index/_settings
{
  "index.search.slowlog.threshold.query.info": "0ms",
  "index.search.slowlog.threshold.fetch.info": "0ms",
  "index.search.slowlog.include.user": true
}
```

A `0ms` threshold logs every search; raise it to keep only slow ones. `include.user` adds the user and the `X-Opaque-Id` to each line, which is what attributes slow searches to users and Kibana applications.

### 4. Install the integration

Install the integration assets from Fleet (*Integrations > Elastic Stack User Activity Monitoring > Install assets*). Fleet installs the ingest pipelines, the destination index templates, creates and starts the transforms and installs the dashboards.

The transforms are continuous. `kibana_activity`, `search_requests` and `slow_searches` check for new source events every minute and process events older than 5 minutes (to allow for ingestion delays); `requests` and `kibana_resources` follow 2 minutes behind them. Dashboards therefore lag the source logs by about 5 to 8 minutes.

On installation the transforms backfill the last 7 days of source events and then keep up with new ones. Depending on the volume of audit logs the backfill takes from a few minutes to about an hour; the transform statistics (*Stack Management > Transforms*) show the progress. The window is the `range` filter on `@timestamp` in each transform's source query.

### Upgrading the integration

When the package is upgraded, Fleet deletes and recreates every transform and its destination index, then the transforms backfill the last 7 days from the source logs. Consequences:

- Stack UAM data older than the backfill window is lost on upgrade, unless you snapshot or reindex the `logs-stack_uam.*-1` indices first. The source audit logs are not touched.
- Any `retention_policy` or source query changes made with `_update` are reset to the package defaults.
- On Elastic Cloud Hosted the recreated transforms run as `elastic/kibana`, which cannot read `elastic-cloud-logs-*`; they report *Privileges check failed* until re-authorised. For each transform run `_stop?force=true`, then `_update` with an empty body `{}` as a user (or API key) that can read the source logs, then `_start`. The same applies after the first installation.
- Transform destination aliases (`logs-stack_uam.<dataset>` pointing at `logs-stack_uam.<dataset>-1`) are not created when Fleet creates the destination index ahead of the transform; the dashboards query the indices directly so this does not affect them. Add the aliases with the `_aliases` API if you want the short names.
- When Fleet keeps an existing destination index, it updates the index template but not the mappings of the index itself, and the destination indices use `dynamic: false`. Fields added by the new version are then stored but not searchable (ES|QL reports *Unknown column*). Either delete the destination index and let the transform rebuild it from the backfill window, or add the new fields with `PUT logs-stack_uam.<dataset>-1/_mapping` (the field list is in the changelog) and run `POST logs-stack_uam.<dataset>-1/_update_by_query` to index the documents written since the upgrade.
- The dashboard controls use the `logs-*` data view. Browsers cache its field list until the data view changes, so a control on a field added by the new version can show *Could not locate field* for users who had Kibana open before the upgrade. Refresh the field list of `logs-*` once (*Stack Management > Data Views > logs-* > Refresh*), which changes the data view version and makes every browser reload the list.
- Dashboards are managed assets and are overwritten by id; duplicate a dashboard before customising it. Dashboard ids are stable, so bookmarks survive.
- Destination index settings (shards, refresh interval) only apply to indices created after the upgrade; an index Fleet keeps retains its old settings. To apply them, rebuild the index as described under *Sizing* (pre-create it with `PUT`; a transform creating its own destination index always uses one shard).
- Changes made to the ingest pipelines (for example the body storage policy) are reset.
- The machine learning module is reinstalled but existing jobs are left as they are.

Upgrading the Elastic Stack itself does not affect the integration: transforms, pipelines and indices are plain cluster objects and the dashboards (saved objects with migration versions) are migrated by Kibana like any other dashboard. The minimum is Kibana 9.1; the package declares `^9.1.0`, so a new package version is needed before a future major. Because every panel is an ES|QL query, a stack upgrade that changes ES|QL behaviour shows up as panel errors rather than as a migration; the dashboards are regenerated and every query re-validated for each package release.

### 5. (Optional) Create the anomaly detection jobs

The integration ships a machine learning module, *Stack UAM: user activity anomalies*, with six anomaly detection jobs on the Stack UAM datasets. Fleet installs the module; the jobs themselves are created on demand because they need a machine learning node:

| Job | Detects | Dataset |
|---|---|---|
| `stack_uam_failed_logins` | unusual number of failed Kibana logins per client address | kibana_activity |
| `stack_uam_unusual_user_activity` | a user far more active than the population of users | kibana_activity |
| `stack_uam_rare_user_action` | a user performing an action they rarely or never perform | kibana_activity |
| `stack_uam_unusual_search_volume` | a user or application issuing far more searches than the population | search_requests |
| `stack_uam_rare_index_for_user` | a user searching an index they rarely or never search | search_requests |
| `stack_uam_slow_search_latency` | unusually high search latency on an index | slow_searches |

Create them from *Machine Learning > Anomaly Detection > Supplied configurations > Stack UAM: user activity anomalies > Create jobs*, or with the API:

```
POST kbn:/internal/ml/modules/setup/stack_uam
{ "startDatafeed": true, "start": 0 }
```

The jobs run every 5 minutes with a 10 minute query delay (the transforms write a few minutes behind the source logs), use between 16 and 32 MB of model memory each and write to the shared results index. Their anomalies feed the *Risk* section of the Executive Summary dashboard; every anomaly links back to the relevant Stack UAM dashboard. Kibana background work (`stack_uam.origination: kibana_task`, service accounts) is excluded so that the models learn what people do.

## Datasets

All datasets are written to `logs-stack_uam.<dataset>` indices that match the Fleet `logs-*` data view and carry `data_stream.dataset`. Records keep the ECS fields of the source event and add `stack_uam.*` fields.

### Kibana activity (`stack_uam.kibana_activity`)

One record per Kibana audit event of the `authentication`, `database` and `iam` categories (the `web` category, `*_find` actions, point in time and reference collection events are excluded, as are Kibana's own background operations that carry no user).

| Field | Description |
| --- | --- |
| `event.category`, `event.type`, `event.action`, `event.outcome` | The audit event classification, unchanged. |
| `stack_uam.domain` | Kind of resource the action is about: `saved_object`, `connector`, `rule`, `alert`, `ad_hoc_run`, `space`, `case`, `ml`, `workflow`, `service_account`, `knowledge_base_entry`, `product_documentation`, `session`, `other`. |
| `stack_uam.operation` | `creation`, `change`, `deletion`, `access` or `authentication`. |
| `stack_uam.write` | True for creation, change and deletion. |
| `stack_uam.denied` | True when the user was not authorized (`event.outcome: failure` on a `database` or `iam` event). |
| `stack_uam.authentication_failed` | True for failed logins. |
| `stack_uam.resource.type`, `.type_label` | Resource type (saved object type, or the domain / a sub type for rules, connectors, cases, ML objects...) and a readable label (Dashboard, Data view, Rule, Anomaly detection job, ...). |
| `stack_uam.resource.id`, `.name`, `.title`, `.has_name` | Resource identity. Name from `kibana.saved_object.name`, or parsed from the message (`[id=x]`, `[name=y]`) for non saved object events. `title` is the name when known, otherwise the id. |
| `stack_uam.actor.type` | `user` or `service_account`. |
| `stack_uam.request_id` | Kibana request id (`trace.id`), the join key with the Elasticsearch side. |
| `stack_uam.client.ip`, `client.geo.*` | Originating client IP (first `X-Forwarded-For` address, otherwise `client.ip`) and its GeoIP location. |
| `stack_uam.time.hour_of_day`, `.day_of_week`, `.day_of_week_num` | UTC time buckets for usage patterns. |
| `kibana.*` | All Kibana audit fields: space, session, saved object type / id / name, authentication provider / type / realm, add_to_spaces, delete_from_spaces, workload. |

### Search requests (`stack_uam.search_requests`)

One record per search type REST request (`_search`, `_async_search`, `_msearch`, `_knn_search`, `_count`, `_eql/search`, `_sql`, `_pit`, `_query`) in the Elasticsearch audit log.

| Field | Description |
| --- | --- |
| `stack_uam.request_id` | Kibana request id parsed from the `X-Opaque-Id` (absent for requests not coming from Kibana). |
| `stack_uam.origination` | `kibana` (user request in Kibana), `kibana_task` (Kibana background work: alerting rules, Fleet and other tasks) or `api` (any other client). |
| `stack_uam.application` | Kibana application (`dashboards`, `discover`, `lens`, `maps`, ...), a readable name for the background task (`Alerting rule: ES query`, `APM telemetry`, `Fleet metrics`, or `Task: <type>` for the ones without a name), `kibana internal` for Kibana requests without an execution context, or `other`. |
| `stack_uam.task` | Raw Kibana task manager task type behind a background request (`alerting:.es-query`, `apm-telemetry-task`, ...). |
| `stack_uam.execution_context.*`, `kibana.saved_object.id` | Kibana execution context and saved object behind the request. |
| `stack_uam.search.endpoint`, `.index`, `.query` | Search API, target indices and request body. |
| `stack_uam.search.date_range.gte`, `.lte`, `.duration`, `.window` | Time window of the query from its first `range` clause (`now-15m`, absolute dates and epoch millis supported). `duration` in milliseconds, `window` bucketed (`0-15m` ... `90d+`). |
| `stack_uam.search.language` | `dsl`, `esql`, `eql` or `sql`, from the endpoint and the body. |
| `stack_uam.search.fields.query`, `.aggregation`, `.sort`, `.returned`, `.runtime`, `.all` | Fields referenced by the request body: in query clauses (`term`, `match`, `range`, `exists`, `multi_match` ...), in aggregations, in `sort`, in `_source` / `fields` / `docvalue_fields` / `stored_fields`, and as `runtime_mappings`. For ES\|QL bodies, identifiers of the query are extracted (keywords and function names excluded). |
| `stack_uam.search.field_count` | Number of distinct fields in `fields.all`. |
| `stack_uam.search.query_types`, `.aggregation_types`, `.functions` | Query clause types (`bool`, `range`, `match_phrase` ...), aggregation types (`terms`, `date_histogram`, `cardinality` ...) and ES\|QL functions / commands used. |
| `stack_uam.search.aggregation_count`, `.has_aggregations`, `.size`, `.from`, `.track_total_hits`, `.source_disabled` | Shape of the request: how many aggregations, whether hits are requested (`size`), pagination offset, `track_total_hits` and `_source: false`. |
| `stack_uam.search.shape`, `.shape_id` | A normalised summary of the request (`dsl query:bool,range,term on:@timestamp,host.name aggs:terms by:host.name size:0`) and its MD5, to group identical query patterns regardless of their literal values. |
| `user.name`, `user.roles`, `source.ip`, `source.geo.*` | Who issued the request and from where. |

Query analysis needs `emit_request_body: true` in the Elasticsearch audit settings; the audit log truncates very large bodies, in which case only the fields present in the truncated body are extracted.

### Slow searches (`stack_uam.slow_searches`)

One record per search slow log line (per shard and phase) with the same attribution fields as search requests, plus `stack_uam.search.phase`, `stack_uam.search.duration` (ms), `stack_uam.search.hits` and `user.realm`. The same query analysis fields are extracted from the slow log `source` when it is present.

### Requests (`stack_uam.requests`)

One record per Kibana request id, joining the Kibana activity and the search requests of that request.

| Field | Description |
| --- | --- |
| `@timestamp`, `stack_uam.request.end`, `.duration_ms` | First and last correlated event. |
| `user.name`, `user.roles`, `client.ip`, `stack_uam.request.space_id`, `.session_id`, `stack_uam.deployment` | Who, and on which deployment. |
| `stack_uam.request.actions`, `.domains`, `.operations`, `.kibana_event_count`, `.write_count`, `.denied_count` | What was done in Kibana. |
| `stack_uam.request.resource_types`, `.resource_titles`, `.resource_ids` | Kibana resources touched (by name). |
| `stack_uam.request.primary_resource.*` | The main resource of the request (dashboard, then visualization, then data view). |
| `stack_uam.request.application`, `.es_search_count`, `.endpoints`, `.indices`, `.max_time_window_ms`, `.correlated` | The Elasticsearch searches triggered by the request. |

### Kibana resources (`stack_uam.kibana_resources`)

A lookup index (`index.mode: lookup`, name `logs-stack_uam.kibana_resources-1`) with one document per saved object id seen in the Kibana audit trail: `kibana.saved_object.id`, `.type`, `.name`, `kibana.space_id`, `stack_uam.resource.title`, `.type_label`, `.last_user`, `.last_action`, `.last_seen`. The documents deliberately carry no `@timestamp`, `event.*` or `user.*` field, because `LOOKUP JOIN` overrides same-named fields of the joined side. Use it from ES|QL:

```
FROM logs-stack_uam.search_requests*
| WHERE kibana.saved_object.id IS NOT NULL
| LOOKUP JOIN logs-stack_uam.kibana_resources-1 ON kibana.saved_object.id
| STATS searches = COUNT(*) BY stack_uam.resource.title, stack_uam.search.index
```

### Node tiers (`stack_uam.node_tiers`)

A lookup index (`index.mode: lookup`) with one document per Elasticsearch node: `elasticsearch.node.id`, `stack_uam.node.name`, `stack_uam.node.roles`, `stack_uam.node.tier` (hot, warm, cold, frozen or none, derived from the data roles), cluster and `last_seen`. It is built by a `latest` transform over the node statistics collected by Stack Monitoring (`.monitoring-es-8-*`, or the `elasticsearch.stack_monitoring.node_stats` dataset of the Elasticsearch integration), so it needs Stack Monitoring to be collected for the monitored cluster. The dashboards join it to the slow log on the node id:

```
FROM logs-stack_uam.slow_searches*
| LOOKUP JOIN logs-stack_uam.node_tiers-1 ON elasticsearch.node.id
| EVAL tier = COALESCE(stack_uam.search.tier, stack_uam.node.tier, "unknown")
| STATS shard_hits = COUNT(*), p95 = PERCENTILE(stack_uam.search.duration, 95) BY tier
```

### Which data tier did a search hit?

Three complementary views, from the most to the least precise:

1. **Slow log, per shard** (`slow_searches`). Each slow log line is one shard phase on one node, so it tells you exactly which concrete backing index and shard ran, and on which node. `stack_uam.search.tier` is set from the index name when ILM mounted it from a snapshot (`partial-*` is the frozen tier, `restored-*` the cold tier). For hot and warm shards the name does not change, so the tier comes from the roles of the node (`node_tiers` lookup, above). Requires slow logging on the indices of interest; with a `0ms` threshold every search is covered.
2. **Request side** (`search_requests` and `slow_searches`). `stack_uam.search.date_range.oldest_age_days` is the age, at the time of the search, of the oldest data the query asks for (time of the search minus the lower bound of the first range clause in the body), bucketed in `date_range.reach`. Compare it with the `min_age` of the warm, cold and frozen phases of your ILM policies: a query asking for data older than the cold `min_age` is served, at least in part, by cold or frozen shards. It says what was asked for, not what was served, but it needs no extra logging.
3. **Audit log, per shard** (not collected by default). Adding `access_granted` to `xpack.security.audit.logfile.events.include` makes Elasticsearch audit every shard level action (`indices:data/read/search[phase/query]`, on the node that holds the shard, with the concrete index and the same `request.id` as the REST request). This covers every search, not only the slow ones, but multiplies the audit volume by the number of shards per search; the integration does not consume these events.

The Elasticsearch audit REST event alone (`url.original`) cannot tell the tier: an index pattern or a data stream spans every tier.

## Dashboards

- **[Stack UAM] Executive Summary**: one page for stakeholders. Active users and sessions, dashboards in use, share of dashboards used in the last 30 days, searches for people, automation share, failed logins, denied actions, p95 slow search; adoption trend and dashboards by audience; content health (dashboards by last use, dashboards nobody has opened recently); risk (failed logins and denied actions over time, anomalies from the machine learning jobs); data and performance (most queried data by people, search load by origin, slowest dashboards for their users). All sections are open; it is meant to be read over 30 or 90 days.
- **[Stack UAM] Kibana Activity Overview**: active users, events, resources touched, writes, failed logins and service account actions; activity over time by operation and domain; top users (events, sessions, resources, writes, denied, spaces, last seen); most used resources by name; hour of day / day of week heat map; client locations; spaces; denied actions and the full action catalogue.
- **[Stack UAM] Saved Objects**: dashboards viewed, single-viewer dashboards, data views used, objects created / changed / deleted, objects without a name; access over time by type; most viewed dashboards and distinct viewers; most used data views; recent changes and writes by type and operation; dashboards by space and objects shared between spaces.
- **[Stack UAM] Authentication and Sessions**: successful / failed logins, failure share gauge, logouts, session clean-up, client IPs and providers; logins over time by outcome; failed logins by user and client IP; providers and realms; per user summary; login locations, client addresses and logins by country.
- **[Stack UAM] Elasticsearch Search Activity**: searches, indices, Kibana share, background and direct API searches, slow search durations; searches by origin and by deployment, over time by application; a Sankey of Kibana application / task to index; dashboards and visualizations behind the searches, by name (lookup join); indices by searches and users; who searches which index; time windows and endpoints; slow searches by index, user and application; storage tiers (shard hits and duration by tier, shard hits over time by tier, how far back searches reach, who reaches old data, cold / frozen / warm shard hits by user and Kibana resource, nodes).
- **[Stack UAM] Query Analysis** (people only by default, the *Origin* control adds background tasks): analysed requests, distinct fields, fields per request, share with aggregations, sizes, ES|QL and scripted queries; most queried fields by clause, aggregation and sort; query shapes and fields per Kibana dashboard or visualization (lookup join); fields by index; query and aggregation types; the most common query shapes; requested sizes and ES|QL functions; fields by user and application.
- **[Stack UAM] Kibana Requests to Elasticsearch**: Kibana requests, correlated share, Elasticsearch searches per request, median duration, largest time window, denied actions; searches over time by Kibana resource; resources ranked by the Elasticsearch searches they trigger; a Sankey of Kibana resource to index; indices searched per resource and who searches which index; users by Elasticsearch load; the list of recent requests.

All dashboards share the same layout. At the top: a Links panel to the other Stack UAM dashboards (it carries the time range over; filters are not carried because each dashboard pins its own dataset filter), one text block with the title, a one-line hook and a bullet per thing the dashboard tells you (in the order of its sections), and a collapsed *Overview* section with the questions it answers, where the data comes from and how to read it. Then the headline: two or three KPI blocks, each a coloured banner with the value for the selected time range, three comparison tiles over fixed windows (last 7, 30 and 90 days, independent of the time picker so that they always read the same way) and a trend, with a breakdown chart at their right; below them a row of smaller tiles for the remaining indicators, each with a caption saying what is counted. Then collapsible sections (Kibana 9.1+), one per question, each with an explainer column on the left: the question, a note on how to read the panels where needed, and in bold what to do about what you see. Only the first section is open by default; expand the others as needed.

The Executive Summary is the exception: its header lists the six detailed dashboards, and after its headline it has one section per detailed dashboard, titled with the dashboard name and the question it answers, each opening with a row of tiles that state the answer followed by the evidence behind them. There are no explainer columns; what each number means and what to do about it is in the panel description (the info icon next to the panel title). The Sankey panels are Vega visualizations fed by the same filters and time range. Charts use the Elastic brand palette; KPI tiles that signal a problem (denied actions, failed logins, deletions) turn pink as soon as they are above zero. Every chart and table is a Lens panel backed by an ES|QL query on the `logs-stack_uam.*` indices (the one exception is the anomalies table on the Executive Summary, which reads the machine learning results index through a data view so that it shows *No results* rather than an error while the jobs do not exist) and carries a description (hover the panel title's info icon) explaining what it shows and how to read it; the query of any panel can be opened and edited from the panel menu. The maps use the `logs-*` data view.

The dashboards use collapsible sections, so the package requires Kibana 9.1 or later.

## Limitations

- Resource names rely on `kibana.saved_object.name` (Kibana 8.18 / 9.0+) for saved objects and on the `[name=...]` fragment of the message for other events. Rules, connectors, cases and ML objects are identified by id.
- Kibana to Elasticsearch correlation relies on Kibana setting the `X-Opaque-Id` header. Requests from other clients appear in `search_requests` as `api` / `other` and are not part of `requests`.
- The query time window is only extracted when the request body (or slow log source) contains a `range` clause with `gte`/`gt` and `lte`/`lt` bounds; `now` based expressions are resolved relative to the event timestamp.
- With Elastic Cloud Hosted log shipping (`elastic-cloud-logs-*`) the field mappings follow the shipping version; the transforms only require `event.dataset`, `@timestamp`, `event.action` and the audit identifiers listed above.
- The transforms only read events in the hot and warm tiers.
- Attribution by name (`kibana_resources`) needs at least one Kibana audit event naming the saved object; objects never opened since the integration was installed appear by id only.
- Tier attribution (`node_tiers`) needs Stack Monitoring node statistics for the monitored cluster; without them hot and warm shards show as `unknown` while cold and frozen shards are still recognised from the index name.
