# PulseCRM — Event-Driven Microservices CRM Platform

**PulseCRM** is a production-ready Customer Relationship Management (CRM) platform built with **6 Node.js microservices**, **Apache Kafka (KRaft)** event streaming, **PostgreSQL** (database-per-service), **Docker & Docker Compose**, **Kubernetes (Kustomize + HPA + Ingress)**, and full-stack observability with **Prometheus** and **Grafana**.

---

## Architecture Overview

```
                                   ┌────────────────────────────────────┐
                                   │     Grafana (Dashboards :3006)     │
                                   │   ▲                                │
                                   │   │ PromQL                         │
                                   │  Prometheus (:9090) ◄── /metrics ──┼── All 6 Services + Kafka Exporter
                                   └────────────────────────────────────┘

Client / Web Console (:3000)
        │
        ▼
┌────────────────────┐
│  1. api-gateway    │  (:3000) Rate Limiting, Correlation IDs, Reverse Proxy, Web UI
└─────────┬──────────┘
          ├──────────────────┬──────────────────┬──────────────────┬───────────────────────────┐
          ▼                  ▼                  ▼                  ▼                           ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐ ┌───────────────────────────┐
│ 2. auth-service  │ │ 3. customer-svc  │ │ 4. lead-service  │ │ 5. deal-service  │ │ 6. notification-analytics │
│     (:3001)      │ │     (:3002)      │ │     (:3003)      │ │     (:3004)      │ │          (:3005)          │
│     auth_db      │ │   customer_db    │ │     lead_db      │ │     deal_db      │ │       analytics_db        │
└────────┬─────────┘ └────────▲─────────┘ └────────┬─────────┘ └────────▲─────────┘ └─────────────▲─────────────┘
         │                    │                    │                    │                         │
         └────────────────────┴────────────────────┴────────────────────┴─────────────────────────┘
                                      Apache Kafka (KRaft :9092)
                   Topics: crm.auth.events | crm.customer.events | crm.lead.events | crm.deal.events
```

### The 6 Microservices

| # | Service | Port | Database | Responsibilities | Kafka Role |
|---|---------|------|----------|------------------|------------|
| 1 | `api-gateway` | `3000` | — | Reverse proxy, rate limiting, correlation IDs, `/health/all`, embedded Web Console | — |
| 2 | `auth-service` | `3001` | `auth_db` | User registration, scrypt password hashing, JWT issuance/verification, RBAC (`admin`, `manager`, `sales_rep`) | Produces `crm.auth.events` |
| 3 | `customer-service` | `3002` | `customer_db` | Customer CRUD, lifecycle stages (`prospect`, `active`, `vip`, `churn_risk`, `churned`), LTV tracking | Produces `crm.customer.events`; Consumes `crm.lead.events` & `crm.deal.events` |
| 4 | `lead-service` | `3003` | `lead_db` | Lead capture, automated scoring (0–100), pipeline status, lead conversion workflow | Produces `crm.lead.events` |
| 5 | `deal-service` | `3004` | `deal_db` | Sales pipeline (`discovery` → `closed_won`/`closed_lost`), weighted forecast, revenue metrics | Produces `crm.deal.events`; Consumes `crm.lead.events` & `crm.customer.events` |
| 6 | `notification-analytics-service` | `3005` | `analytics_db` | Real-time notifications, full event audit log, CRM KPIs & funnel conversion metrics | Consumes all 4 CRM Kafka topics |

### Event-Driven Workflows (Kafka)
- **Lead Conversion (`lead.converted`)**: Converting a lead in `lead-service` publishes `lead.converted` to `crm.lead.events`.
  - `customer-service` consumes it and automatically provisions a Customer account (`customer.created`).
  - `deal-service` consumes it and opens an initial `discovery` Deal linked to the customer (`deal.created`).
  - `notification-analytics-service` updates conversion KPIs and creates real-time notifications.
- **Deal Closed Won (`deal.won`)**: Closing a deal in `deal-service` publishes `deal.won` to `crm.deal.events`.
  - `customer-service` automatically increments the customer's Lifetime Value (LTV) and promotes accounts ≥ `$50,000` to `vip`.
  - `notification-analytics-service` updates live revenue KPIs & Prometheus gauges (`crm_analytics_revenue_won_usd`) and triggers celebration alerts.

---

## Quick Start with Docker Compose

1. Copy environment variables (optional — defaults are pre-configured):
   ```bash
   cp .env.example .env
   ```
2. Build and launch the entire stack (PostgreSQL, Kafka, Kafka UI, all 6 microservices, Kafka Exporter, Prometheus, Grafana):
   ```bash
   docker compose up --build -d
   ```
3. Access the platform:
   - **PulseCRM Web Console & API Gateway**: `http://localhost:3000` (Default Admin: `admin@pulsecrm.io` / `Admin123!`)
   - **Cluster Health Check**: `http://localhost:3000/health/all`
   - **Grafana Dashboards**: `http://localhost:3006` (Login: `admin` / `admin`)
   - **Prometheus**: `http://localhost:9090`
   - **Kafka UI**: `http://localhost:8080`

---

## Deploying to Kubernetes

1. Build container images for the 6 microservices (or push to your registry and update image tags in `k8s/services/*.yaml`):
   ```bash
   docker build -t pulsecrm/api-gateway:1.0.0 -f services/api-gateway/Dockerfile .
   docker build -t pulsecrm/auth-service:1.0.0 -f services/auth-service/Dockerfile .
   docker build -t pulsecrm/customer-service:1.0.0 -f services/customer-service/Dockerfile .
   docker build -t pulsecrm/lead-service:1.0.0 -f services/lead-service/Dockerfile .
   docker build -t pulsecrm/deal-service:1.0.0 -f services/deal-service/Dockerfile .
   docker build -t pulsecrm/notification-analytics-service:1.0.0 -f services/notification-analytics-service/Dockerfile .
   ```
2. Deploy the full stack (namespaces, ConfigMap, Secrets, Postgres StatefulSet, Kafka KRaft StatefulSet + Topic Init Job + Kafka Exporter, 6 Microservices with HPAs, Prometheus with K8s pod discovery & alerts, Grafana with pre-loaded dashboards, and Ingress):
   ```bash
   kubectl apply -k k8s/
   ```
3. *(Optional)* If your cluster runs **kube-prometheus-stack** (Prometheus Operator), also apply the `ServiceMonitor` and `PrometheusRule` CRDs:
   ```bash
   kubectl apply -f k8s/monitoring/servicemonitors.yaml
   ```
4. Port-forward locally if not using Ingress:
   ```bash
   kubectl -n crm-platform port-forward svc/api-gateway 3000:3000
   kubectl -n crm-monitoring port-forward svc/grafana 3006:3000
   kubectl -n crm-monitoring port-forward svc/prometheus 9090:9090
   ```

---

## Monitoring (Prometheus & Grafana)

All 6 microservices expose `/metrics` in Prometheus exposition format via `@pulsecrm/shared` (`prom-client`):
- **HTTP & Runtime**: `crm_http_requests_total`, `crm_http_request_duration_seconds`, `crm_http_requests_in_flight`, `crm_nodejs_*`
- **Kafka**: `crm_kafka_events_produced_total`, `crm_kafka_events_consumed_total`, `crm_kafka_event_processing_seconds`, plus `kafka_consumergroup_lag` from `kafka-exporter`
- **CRM Business KPIs**: `crm_customers_total`, `crm_leads_total`, `crm_lead_conversions_total`, `crm_deals_total`, `crm_deal_pipeline_value_usd`, `crm_deals_won_revenue_usd_total`, `crm_analytics_revenue_won_usd`, `crm_analytics_lead_conversion_rate`, `crm_notifications_dispatched_total`

Two Grafana dashboards are auto-provisioned:
1. **PulseCRM — Microservices & Infrastructure Overview** (`monitoring/grafana/dashboards/crm-microservices-overview.json`)
2. **PulseCRM — Business KPIs & Kafka Event Streaming** (`monitoring/grafana/dashboards/crm-business-kafka.json`)

Alert rules are defined in `monitoring/prometheus/alerts.yml` (service down, high 5xx error rate, high p95 latency, heap exhaustion, Kafka consumer lag, and Kafka consumer errors).

---

## Local Testing (No Docker Required)

Install Node.js workspace dependencies and run the end-to-end 6-microservice test suite + infrastructure validation:

```bash
npm install
npm test
npm run validate:infra
```
