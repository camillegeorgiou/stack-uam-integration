# Stack UAM: user activity monitoring for the Elastic Stack

Stack UAM turns the Kibana and Elasticsearch audit logs into answers about how a deployment is actually used: who logs in, which dashboards people open, which data they query, what each dashboard costs in Elasticsearch searches, what is slow, and what has become shelfware. It ships as an Elastic integration package that Fleet installs in one step: ingest pipelines, continuous transforms, seven ES|QL dashboards and optional anomaly detection jobs.

Requirements:

- A monitoring cluster running Kibana 9.1 or later (the dashboards use collapsible sections) with a Platinum or Enterprise subscription (audit logging).
- Audit logging enabled on the monitored Kibana and Elasticsearch, with `xpack.security.audit.logfile.events.emit_request_body: true` on Elasticsearch so that queries can be analysed. The monitored and monitoring deployments can be the same one.
- The audit and slow logs landing on the monitoring cluster, through the Kibana and Elasticsearch integrations (Elastic Agent) or Elastic Cloud Hosted *Logs and metrics* shipping.

Setup, settings for Cloud and self-managed, sizing, retention and a field reference are in the package documentation: [`packages/stack_uam/docs/README.md`](packages/stack_uam/docs/README.md). That document is also what Fleet shows on the integration page.

## Install

Download `stack_uam-<version>.zip` from the [releases](../../releases) (or build it, below) and upload it in Kibana under **Integrations > Upload integration**, or with the API:

```
curl -u elastic:... -H 'kbn-xsrf: x' -H 'Content-Type: application/zip' \
  -X POST "$KIBANA_URL/api/fleet/epm/packages" --data-binary @stack_uam-0.6.4.zip
```

Then follow the setup steps in the package README (audit settings on the monitored cluster, optional anomaly jobs). The dashboards appear under **Dashboards** with the `[Stack UAM]` prefix; start with the Executive Summary.

## Repository layout

| Path | Contents |
|---|---|
| `packages/stack_uam/` | The integration package, in the layout of [elastic/integrations](https://github.com/elastic/integrations): `manifest.yml`, `changelog.yml`, `elasticsearch/ingest_pipeline/` (seven pipelines), `elasticsearch/transform/` (six transforms with their field definitions), `kibana/dashboard/` (seven dashboards), `kibana/ml_module/` (anomaly jobs), `docs/README.md` and `img/`. |
| `tools/unmanage_dashboards.py` | Makes the Fleet-installed dashboards editable again, in every space, without creating copies. |
| `tools/gen_dashboards.py` | Generated the original seven dashboards (every panel an ES|QL query validated against a cluster). The shipped dashboards are now the Kibana exports; see *Development*. |
| `archi-dagrams/` | Mermaid source and rendered PNG of the architecture diagram (the PNG is also in `packages/stack_uam/img/`). |

## Architecture

```mermaid
flowchart LR
    subgraph MON["Monitored cluster(s)"]
        direction TB
        U[/"People, API clients,<br/>Kibana background tasks"/]
        KB["Kibana<br/>audit log (JSON)"]
        ES["Elasticsearch<br/>audit log + search slow log"]
        U -->|"click, login, search"| KB
        KB -->|"ES request carrying<br/>X-Opaque-Id = trace.id"| ES
    end

    subgraph SHIP["Collection"]
        direction TB
        AG["Elastic Agent<br/>Kibana + Elasticsearch integrations"]
        CL["or Cloud Hosted<br/>Logs and metrics shipping"]
    end
    KB --> AG
    ES --> AG
    KB -.-> CL
    ES -.-> CL

    subgraph UAM["Monitoring cluster: Stack UAM package"]
        direction TB
        subgraph SRC["Source data streams"]
            KA["logs-kibana.audit-*"]
            EA["logs-elasticsearch.audit-*"]
            SL["logs-elasticsearch.slowlog-*"]
            SM["Stack Monitoring<br/>node stats (optional)"]
        end
        subgraph T1["Stage 1: continuous transforms, every 1 min, 5 min delay"]
            KACT["kibana_activity<br/>1:1 + pipeline<br/>90 d"]
            SREQ["search_requests<br/>1:1 + pipeline<br/>30 d"]
            SSRCH["slow_searches<br/>1:1 + pipeline<br/>30 d"]
        end
        subgraph T2["Stage 2: derived, 2 min behind"]
            REQ["requests<br/>pivot by request id<br/>90 d"]
            RES["kibana_resources<br/>lookup index"]
            NT["node_tiers<br/>lookup index"]
        end
        DASH["7 ES|QL dashboards<br/>Executive Summary, Overview, Saved Objects,<br/>Authentication, Search Activity, Query Analysis, Requests"]
        ML["ML module<br/>(optional anomaly jobs)"]

        KA --> KACT
        EA --> SREQ
        SL --> SSRCH
        SM --> NT
        KACT --> REQ
        SREQ --> REQ
        KACT --> RES
        KACT --> DASH
        SREQ --> DASH
        SSRCH --> DASH
        REQ --> DASH
        RES -->|"LOOKUP JOIN<br/>saved object id"| DASH
        NT -->|"LOOKUP JOIN<br/>node id"| DASH
        KACT --> ML
        SREQ --> ML
    end
    AG --> SRC
    CL -.-> SRC
```

Kibana and Elasticsearch audit themselves. The audit and slow logs land on the monitoring cluster. Three continuous transforms copy each event through an ingest pipeline that normalises and enriches it (`kibana_activity`, `search_requests`, `slow_searches`): who acted, on which resource, from which application, which indices and fields a query touched, its shape and time window. A second stage correlates Kibana requests with the Elasticsearch searches they caused, joined on the request id that Kibana forwards as `X-Opaque-Id` (`requests`), and maintains two lookup indices (`kibana_resources` for saved object names and last use, `node_tiers` for data tiers). Seven ES|QL dashboards read the result. The step-by-step version is in the *Architecture* section of the package README.

## Dashboards

| Dashboard | Question it answers |
|---|---|
| Executive Summary | One page for stakeholders: headline numbers, then one section per dashboard below with its answers and the evidence. |
| Kibana Activity Overview | What is happening in Kibana: who, how often, doing what, on which resources, from where and when. |
| Saved Objects | Which dashboards and data views earn their keep, which are shelfware, who changes what. |
| Authentication and Sessions | Who logs in, how, from where, who fails, and anything unusual (with the anomaly jobs). |
| Elasticsearch Search Activity | Who makes Elasticsearch work, people or automation, on which indices, and what is slow. |
| Query Analysis | What the queries ask for: fields, clause and aggregation types, sizes, recurring shapes. People only by default; the *Origin* control adds background tasks. |
| Kibana Requests to Elasticsearch | One click in Kibana, how many searches, which dashboards cost the most. |

Every panel has a description (the info icon next to its title) saying what it shows and what to do about it. Dashboards installed by Fleet are *managed* (read-only); duplicate one to customise it, or re-import it with `managed: false`.

## Development

Build and validate the package with [elastic-package](https://github.com/elastic/elastic-package):

```
cd packages/stack_uam
elastic-package check      # lint + build -> build/packages/stack_uam-<version>.zip
elastic-package install    # install into the Kibana configured for elastic-package
```

The dashboards shipped in `packages/stack_uam/kibana/dashboard/` are the saved objects exported from Kibana after review and editing, taken as they are (only the Fleet tag references and Kibana's timestamps are stripped, and the ids mapped back to the package ids). To update them: edit in Kibana, export the seven dashboards (`POST /api/saved_objects/_export`, type `dashboard`, `excludeExportDetails: true`), drop `created_at`, `updated_at`, `created_by`, `updated_by`, `version`, `originId`, the `fleet-*` tag references, set `managed: false`, and save each as `<id>.json`.

`tools/gen_dashboards.py` produced the original dashboards and is kept as a complete, validated starting point. It writes to `build/generated-dashboards/` by default; `UAM_WRITE_PACKAGE=1` makes it overwrite the shipped dashboards (which discards the hand edits):

```
UAM_ES=https://<es-host>:9200 UAM_AUTH='ApiKey <key>' python3 tools/gen_dashboards.py
```

`UAM_ES` defaults to `https://127.0.0.1:9200` and `UAM_AUTH` to `elastic:changeme` (the elastic-package stack). The cluster must have the `logs-stack_uam.*` indices, because the script learns the result columns of every query from it. Results are cached in `tools/.esql_cache.json` (not committed); `UAM_NO_CACHE=1` validates everything again.

Dashboards installed by Fleet are managed (read-only). To edit them in place, in every space Fleet installed them into:

```
KIBANA_URL=https://<kibana-host> KIBANA_AUTH='ApiKey <key>' python3 tools/unmanage_dashboards.py
```

It overwrites the very objects Fleet tracks with `managed: false`, so it adds no copies and the next Fleet install replaces them again (run it again afterwards).

Releasing a version: bump `version` in `packages/stack_uam/manifest.yml`, add a `changelog.yml` entry, set `fleet_transform_version` on any transform whose definition or destination pipeline changed (Fleet only recreates transforms whose version changed), run `elastic-package check`, and attach the zip to a GitHub release. Uploading a package with the same version number to Fleet reinstalls it: dashboards go back to managed, transforms are recreated and backfill their source window (7 days by default) again.
