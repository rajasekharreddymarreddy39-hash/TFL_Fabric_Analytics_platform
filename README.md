
# London Transit Reliability Analytics Platform using Microsoft Fabric

## Project Overview

This project is a Microsoft Fabric analytics project built to analyze Transport for London (TfL) operational transit data using a Lakehouse architecture.

The project uses Bronze, Silver, and Gold layers to ingest, transform, and analyze operational data from TfL APIs.

The project focuses on:
- Transit reliability analysis
- Real-time arrivals analysis
- Station congestion analysis
- KPI modeling
- Pipeline orchestration using Microsoft Fabric

The project was built to practice modern data engineering and Lakehouse concepts using:
- Microsoft Fabric
- PySpark
- Delta Lake
- Fabric Pipelines
- Lakehouse Architecture


## Gold KPI Models

The project includes multiple Gold KPI models for transit operations analysis.

### Station Wait Time KPIs
Analyzes:
- Average wait times by station
- Passenger waiting trends
- Station-level operational performance

### Line Performance KPIs
Analyzes:
- Underground line reliability
- Average arrival performance
- Operational throughput by line

### Directional Traffic KPIs
Analyzes:
- Inbound vs outbound traffic patterns
- Direction-based congestion analysis
- Traffic distribution trends

### Platform Reliability KPIs
Analyzes:
- Platform congestion indicators
- Platform activity volume
- Wait time distribution across platforms

### Destination Reliability KPIs
Analyzes:
- Destination-based traffic demand
- Arrival frequency by destination
- Operational destination patterns


## Architecture Overview

The platform follows a modern Medallion Lakehouse Architecture implemented using Microsoft Fabric.

### Bronze Layer
Raw transit data ingestion from TfL APIs.

Tables:
- bronze_tfl_line_status
- bronze_tfl_stations
- bronze_tfl_arrivals

Purpose:
- Store raw API responses
- Preserve source telemetry
- Support schema evolution and replayability

---

### Silver Layer
Cleaned and transformed operational datasets.

Tables:
- silver_tfl_line_status
- silver_tfl_stations
- silver_tfl_arrivals

Purpose:
- Flatten nested JSON structures
- Standardize schemas
- Prepare analytics-ready datasets

---

### Gold Layer
Business focused KPI models and analytics datasets.

Tables:
- gold_tfl_station_wait_kpis
- gold_tfl_line_performance_kpis
- gold_tfl_directional_traffic_kpis
- gold_tfl_platform_reliability_kpis
- gold_tfl_destination_reliability_kpis

Purpose:
- Business reporting
- Operational analytics
- Reliability monitoring
- Congestion analysis
- Transit data analysis

## Pipeline Orchestration

The project uses Microsoft Fabric Pipelines to execute notebooks and manage workflow dependencies.

### Current Orchestration Flow

TfL APIs  
↓  
Line Status Ingestion Notebook  
↓  
Stations Ingestion Notebook  
↓  
Arrivals Ingestion Notebook  
↓  
Gold KPI Modeling  

### Current Implementation
- Notebook activity execution
- Sequential notebook workflow
- Dependency-based execution
- PySpark ELT processing
- Microsoft Fabric pipeline usage

### Operational Considerations
Due to limited Spark concurrency in the Microsoft Fabric trial environment, notebooks were executed sequentially to avoid compute capacity issues.

### Future Enhancements
- Automated scheduling
- Retry policy implementation
- Event-based orchestration
- Monitoring and alerting
- Advanced workload management


## Technologies Used

- Microsoft Fabric
- PySpark
- Delta Lake
- Fabric Lakehouse
- Fabric Data Factory Pipelines
- Power BI
- GitHub
- REST APIs
- Transport for London (TfL) APIs


## Governance and GDPR Considerations

The project processes publicly available transit operational data

### Governance Principles
- No personally identifiable information (PII) is processed
- Operational telemetry is used strictly for analytics purposes
- Lakehouse architecture supports data lineage and traceability
- Delta Lake enables schema consistency and auditability

### GDPR Considerations
Basic GDPR considerations included:
- Data minimization
- Purpose limitation
- Operational transparency
- No passenger-level data retention

### Security Considerations
Future enterprise enhancements may include:
- Role-based access control (RBAC)
- Workspace-level security policies
- Pipeline access governance
- Audit logging and monitoring

## CI/CD Roadmap

Future improvements for the project include CI/CD integration and automated deployment strategies.

### Planned Enhancements
- GitHub integration with Microsoft Fabric
- Automated deployment pipelines
- Environment promotion:
  - Development
  - Test
  - Production
- Notebook version control
- Automated testing and validation



## Future Enhancements

Planned future enhancements for the platform include:

- Real-time streaming analytics
- Event-driven orchestration
- Predictive delay forecasting
- Congestion prediction models
- Advanced Power BI dashboards
- Automated alerting and monitoring
- Data quality validation frameworks
- Fabric deployment pipelines
- Machine learning-based anomaly detection


## Repository Structure

TFL_Fabric_Analytics_Platform

── architecture
── dashboards
── data-ingestion
── docs
── governance
── lakehouse
── ml-models
── monitoring
── notebooks
── pipelines
── tests
── README.md


## Learning Outcomes

This project helped strengthen practical experience in:
- Microsoft Fabric Lakehouse architecture
- PySpark data engineering
- Pipeline orchestration
- Delta Lake concepts
- KPI modeling
- Fabric notebooks and pipelines