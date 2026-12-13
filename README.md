# Elastic Stack UAM Guide

## **Intro**

This repo contains instructions on the full set of activities to enable User Activity Monitoring in Kibana. The approach is broken into Kibana Auditing and Elasticsearch Auditing and documented in such a way that either or both can be delivered.

This guide assumes the following:
* A Platinum or Enterprise Subscription level (https://www.elastic.co/subscriptions) - see rows: Elasticsearch audit logging, Kibana audit logging
* Relevant permissions to access system indices in the cluster

Elastic Only: Full implemntation details can be found here: [Tech Spec Doc](https://docs.google.com/document/d/1oSk9hzIgNVXayvFwpSDfd0t0mm8W5r3zaYvj2P7raK8/edit)

=======
Folders for each deployment mechanism contain a tailored README.md.

 ## **Repo Structure**

### Fleet integration package (recommended):

 0. **packages/stack_uam**

Contents:
- An Elastic integration package (same layout as [elastic/integrations](https://github.com/elastic/integrations)) that replaces the manual / scripted deployments below for Kibana 8.18+ / 9.x. Fleet installs four continuous transforms and ingest pipelines that derive the `logs-stack_uam.*` datasets from the Kibana / Elasticsearch audit and slow logs, plus the dashboards. See `packages/stack_uam/docs/README.md` for setup.
- Build and validate with [elastic-package](https://github.com/elastic/elastic-package):

  ```
  cd packages/stack_uam
  elastic-package check          # lint + build -> build/packages/stack_uam-<version>.zip
  elastic-package install        # install into the Kibana configured for elastic-package
  ```

  The built zip can also be uploaded through Fleet (`POST /api/fleet/epm/packages` with `Content-Type: application/zip`).

#### Architecture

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

  Kibana and Elasticsearch audit themselves; the Kibana and Elasticsearch integrations (or Cloud Hosted log shipping) land the audit and slow logs on the monitoring cluster; three continuous transforms normalise and enrich them through ingest pipelines (`kibana_activity`, `search_requests`, `slow_searches`); a second stage correlates Kibana requests with the Elasticsearch searches they caused (`requests`) and maintains lookup indices (`kibana_resources`, `node_tiers`); seven ES|QL dashboards read the result. The step-by-step description is in the *Architecture* section of `packages/stack_uam/docs/README.md`; the rendered diagram and its Mermaid source are in `archi-dagrams/stack_uam_package_architecture.{png,mmd}` (re-render with `npx -y @mermaid-js/mermaid-cli -i archi-dagrams/stack_uam_package_architecture.mmd -o packages/stack_uam/img/architecture.png -s 2`).

### Deployment mechanisms: 

 1. **automated-cloud**

Contents:
- Python package to deploy full Stack UAM, in ESS.

 2. **automated-cloud-slowlogging**
 
 Contents:
 - Python package to deploy slowlogging as an extension of / independent to Stack UAM, in ESS.

 3. **manual-cloud**

 Contents:
- Assets to manually deploy full Stack UAM, in ESS.

 4. **manual-onprem-combined**

  Contents:
- Assets to manually deploy Stack UAM / Slowlogging in an on-premise environment.

  
 5. **non-ccr-multicluster**

  Contents:
- Assets to manually deploy Stack UAM to multiple clusters and/or without the req for CCR.

### Kibana Assets: 

5. **assets**

Contents:
- Dashboard exports:
   - 8.11-dashboard.ndjson (Full Stack UAM dashboard collection compatible with versions >= 8.11 )
   - pre8.11-dashboard.ndjson (Full Stack UAM dashboard collection compatible with versions <= 8.11 )
   - post8.14-dashboard.ndjdson (Full Stack UAM dashboard collection compatible with versions <= 8.14 )
   - query-test.ndjson (Testing dashboard for query extraction)
   - slowlog.ndjsonn (Slowlog-only dashboard)
