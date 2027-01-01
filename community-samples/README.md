
# Microsoft Fabric Community Samples

Explore practical, community-developed samples that demonstrate how to use Microsoft Fabric for data engineering, data integration, real-time intelligence, data science, analytics, and AI.

[Sample catalogue](#sample-catalogue) · [Getting started](#getting-started) · [Contributing](#contributing) · [Learning resources](#learning-resources)

> [!WARNING]
> These samples are provided as-is and are not officially supported.
> Review the code, dependencies, configuration, and security considerations before running any sample in your environment.
> For questions, visit the [Microsoft Fabric Community](https://community.fabric.microsoft.com/).

## Sample catalogue

Find samples and datasets based on your learning objectives and areas of interest.

| Sample | Workloads and focus areas | Description | Resources |
|---|---|---|---|
| [Metadata-driven Data Ingestion Framework](#metadata-driven-data-ingestion-framework) | Data Factory, Lakehouse, Data Warehouse | Configurable initial and incremental ingestion with auditing and monitoring. | [Documentation](./Metadata-driven%20Ingestion%20Framework/) |
| [PII SparkShield](#pii-sparkshield) | Data Engineering, Lakehouse, Data Factory | PII detection, redaction, synthetic data replacement, hashing, and masking with PySpark. | [Documentation](./PII%20SparkShield/) |
| [Real-Time Intelligence L400](#real-time-intelligence-l400) | Real-Time Intelligence | Sales order header and detail datasets. | [Datasets](./Real-Time-Intelligence-L400/) |
| [The Foodwaste Hack](#the-foodwaste-hack) | Lakehouse, Power BI, Data Activator, OpenAI | AI-assisted food inventory management and recipe recommendations. | [Repository](https://github.com/AllgeierSchweiz/aihackers) |
| [Automating synthetic data creation & reporting using Microsoft Fabric](#automating-synthetic-data-creation--reporting-using-microsoft-fabric) | Lakehouse, Data Science, OpenAI | Generate realistic synthetic datasets for analytics and reporting scenarios. | [Repository](https://github.com/corneliascode/Automating-synthetic-data-creation-reporting-using-Microsoft-Fabric-) |

## Getting started

1. **Choose a sample:** Select a sample or dataset from the catalogue.
2. **Review prerequisites:** Check the documentation, dependencies, permissions, and licensing requirements.
3. **Prepare your environment:** Configure the required Microsoft Fabric workspace and resources.
4. **Explore the sample:** Follow the available setup and execution instructions.
5. **Validate the results:** Review functionality, security, and performance before adapting the sample for production use.

If you are new to Microsoft Fabric, start with the [Microsoft Fabric learning path](https://learn.microsoft.com/training/paths/get-started-fabric/).

## Samples

### Metadata-driven Data Ingestion Framework

A metadata-driven framework for managing and auditing data ingestion in Microsoft Fabric. It supports initial and incremental ingestion through centralized configuration and control tables.

The documented source implementation demonstrates ingestion from Azure PostgreSQL Database into a Fabric Lakehouse. The framework also describes Lakehouse tables, Lakehouse files, and Data Warehouse as target formats.

**Key concepts**

- Metadata-driven ingestion and control tables
- Initial and incremental data loads
- Ingestion auditing and performance metrics
- Configuration management
- Success and failure notifications
- Reporting

**Resources:** [Sample documentation](./Metadata-driven%20Ingestion%20Framework/) · [PostgreSQL to Fabric Lakehouse implementation](./Metadata-driven%20Ingestion%20Framework/PostgreSQL%20to%20Fabric%20Lakehouse/)

### PII SparkShield

Explore approaches to detecting and anonymizing personally identifiable information (PII) using PySpark, Microsoft Presidio, Faker, and Microsoft Fabric.

The sample includes notebooks demonstrating PII detection and redaction, synthetic data replacement, and built-in PySpark hashing and masking functions.

**Key concepts**

- PII detection in structured and unstructured text
- Redaction using Microsoft Presidio
- Synthetic data generation using Faker
- Hashing and masking using PySpark
- Performance optimization using Pandas UDFs and broadcasting

> [!NOTE]
> The sample currently documents English-language support only. Review its limitations and validate the effectiveness of the privacy techniques before applying them to sensitive data.

**Resources:** [Sample documentation](./PII%20SparkShield/)

### Real-Time Intelligence L400

This directory contains sales order datasets for Real-Time Intelligence learning scenarios.

**Available datasets**

| File | Description |
|---|---|
| [SalesOrderHeader.csv](./Real-Time-Intelligence-L400/SalesOrderHeader.csv) | Sales order header data |
| [SalesOrderDetail.csv](./Real-Time-Intelligence-L400/SalesOrderDetail.csv) | Sales order detail data |

The directory contains sample data rather than a standalone implementation or deployment guide.

**Resources:** [Dataset directory](./Real-Time-Intelligence-L400/) · [Real-Time Intelligence documentation](https://learn.microsoft.com/fabric/real-time-intelligence/)

### The Foodwaste Hack

Explore how Power Apps, Microsoft Fabric, and AI can work together to help minimise household food waste.

The project combines food inventory tracking with product information stored in a Lakehouse, AI-assisted expiration date estimation, recipe recommendations, and automated notifications.

**Key concepts**

- Food inventory management using Power Apps
- Product information stored in a Lakehouse
- AI-assisted expiration date estimation
- AI-generated recipe recommendations
- Automated notifications using Fabric Data Activator

**Resources:** [Project repository](https://github.com/AllgeierSchweiz/aihackers) · [Video demonstration](https://youtu.be/hgCOdZzBuq4)

### Automating synthetic data creation & reporting using Microsoft Fabric

Explore synthetic data generation as an approach to reducing reliance on sensitive datasets in analytics and reporting scenarios.

The project demonstrates how Microsoft Fabric can support synthetic data creation and reporting, particularly in environments that handle personally identifiable information, financial records, and proprietary business information.

**Key concepts**

- Synthetic data generation
- Privacy-conscious data preparation
- Data science and reporting using Microsoft Fabric
- Reduced reliance on sensitive source datasets

Synthetic data should be evaluated for privacy risks, representativeness, and suitability before use.

**Resources:** [Project repository](https://github.com/corneliascode/Automating-synthetic-data-creation-reporting-using-Microsoft-Fabric-) · [Video demonstration](https://youtu.be/2XKAw3h9W0Y)

## Contributing

Community contributions are welcome. You can help improve this repository by correcting documentation, enhancing existing samples, or proposing new community samples.

Before submitting a pull request:

- Review the [contribution guidelines](../CONTRIBUTING.md).
- Include appropriate documentation, prerequisites, and setup instructions.
- Provide applicable source code and dataset licensing information.
- Ensure that the sample is functional and tested.
- Do not include sensitive, personal, or proprietary information.
- Follow the [Microsoft Open Source Code of Conduct](../CODE_OF_CONDUCT.md).

Most contributions require a [Contributor License Agreement (CLA)](https://cla.microsoft.com/). Follow the instructions provided by the CLA bot when submitting your pull request.

## Learning resources

| Resource | Description |
|---|---|
| [Microsoft Fabric documentation](https://learn.microsoft.com/fabric/) | Official documentation and technical guidance |
| [Microsoft Fabric learning path](https://learn.microsoft.com/training/paths/get-started-fabric/) | Self-paced learning for getting started with Fabric |
| [Microsoft Fabric Community](https://community.fabric.microsoft.com/) | Technical discussions, questions, and community support |
| [Microsoft Fabric Samples](../README.md) | Explore additional documentation and feature samples |
