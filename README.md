# RAIS Open Data Processing

R scripts for processing Brazilian RAIS (*Relação Anual de Informações Sociais*) public microdata into partitioned Apache Parquet datasets using `vroom` and `arrow`.

## Background

This repository complements and updates the original tutorial:

[Trabalhando com bases de dados grandes — Um tutorial de vroom e parquet utilizando os microdados da RAIS](https://rpubs.com/mstivali/RAIS1) (in Portuguese).

The scripts improve the original implementation by providing standardized variable names, explicit column types, improved handling of missing values, and validation of parsing problems.

## Available scripts

| Script | Description |
|---|---|
| `process_rais_vinculos_2021.R` | Processes RAIS 2021 employment records in TXT format. |
| `process_rais_vinculos_2025.R` | Processes RAIS 2025 employment records in COMT format. |

Each script can be executed independently.

The current version covers employment records (*vínculos*) only.

## Data source

The original RAIS public microdata are available from the Brazilian Ministry of Labour and Employment (MTE):

ftp://ftp.mtps.gov.br/pdet/microdados/

The original and processed datasets are not distributed with this repository.

## Requirements

The scripts require R and the following packages:

```r
install.packages(c("arrow", "vroom", "tidyverse", "fs"))
```

## Usage

1. Download and extract the original RAIS employment records.
2. Edit the input and output directory paths at the beginning of the corresponding script.
3. Run the script.

The scripts process one regional file at a time, standardize variable names and types, check for parsing problems, and write partitioned Parquet datasets.

The output directory for the corresponding year should be empty before reprocessing the data.

## Dataset structure

The resulting datasets are partitioned by year (`ano`), employment status on December 31 (`va_3112`), and state (`uf`).

```text
parquet/
├── ano=2021/
│   ├── va_3112=false/
│   └── va_3112=true/
└── ano=2025/
    ├── va_3112=false/
    └── va_3112=true/
```

This structure allows efficient queries without loading the entire dataset into memory.

## Querying the data

Multiple years can be accessed as a single dataset:

```r
library("arrow")
library("tidyverse")

rais <- open_dataset(
  "D:/Data/RAIS/parquet/",
  format = "parquet",
  unify_schemas = TRUE
)

rais %>%
  count(ano, va_3112) %>%
  arrange(ano, va_3112) %>%
  collect()
```

The `unify_schemas` argument accounts for differences in the variables available across years.

When opening the partitioned dataset, `va_3112` may be represented as a character variable rather than a logical variable.

## Known data issues

The original RAIS microdata contain formatting inconsistencies that require special treatment during import.

In the 2021 files:

- Two columns share the original name `Tipo Estab`. They are renamed to `estab_tipo` and `estab_tipo_nome`.
- Unclassified observations appear in different forms, including malformed and truncated missing value markers.
- The malformed occupational code `"0000-1"` is treated as a missing value.

Occupational codes (CBO) are stored as character strings to preserve leading zeros and ensure consistency across years.

Other original numerical codes, including `-1`, are preserved. Users should consult the official documentation when interpreting these codes.

The scripts explicitly check for parsing problems and interrupt processing if unresolved issues are detected.

## Memory requirements

The scripts process one regional RAIS file at a time, releasing memory between iterations.

Although the entire RAIS dataset does not need to fit into RAM, sufficient memory is required to process the largest individual input file.

On systems with limited RAM, individual files can be processed in smaller batches using the `skip` and `n_max` arguments of `vroom()`. Each batch must be written using unique output filenames.

The original tutorial discusses this alternative approach.

## Validation

The scripts were tested using all regional files for 2021 and 2025. The resulting datasets were also queried jointly.

| Year | Active employment records | Inactive employment records | Total records |
|---|---:|---:|---:|
| 2021 | 48,728,871 | 21,793,110 | 70,521,981 |
| 2025 | 60,691,770 | 31,018,492 | 91,710,262 |

These figures refer to the processed datasets.

## Author

Matheus Stivali

November 2026

## License

MIT License.