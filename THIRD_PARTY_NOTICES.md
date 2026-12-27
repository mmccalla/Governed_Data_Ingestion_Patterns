# Third-party notices

The [Apache License 2.0](LICENSE) applies to the work of this project. The software below keeps its own licence.

## Files in this repository

| File | Source | Licence | Changes |
|---|---|---|---|
| `schemas/odcs-json-schema-v3.1.0.json` | [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard), branch `main` | Apache-2.0 | None |
| `schemas/odps-json-schema-v1.1.0.json` | [Open Data Product Standard](https://github.com/bitol-io/open-data-product-standard), tag `v1.1.0` | Apache-2.0 | None |

## Software in the runtime image

| Software | Licence | Location of the licence text |
|---|---|---|
| Open Policy Agent (official binary) | Apache-2.0 | `/app/LICENSE` has the same licence |
| `psycopg`, `psycopg-binary` | LGPL-3.0-only | `*.dist-info` folder of the package |
| `psycopg2-binary` | LGPL with exceptions | `*.dist-info` folder of the package |
| `paramiko` | LGPL-2.1 | `*.dist-info` folder of the package |
| `certifi` | MPL-2.0 | `*.dist-info` folder of the package |
| Other Python packages in `requirements.lock` | MIT, BSD, Apache-2.0 or PSF-2.0 | `*.dist-info` folder of the package |
| Debian packages and Python of the base image | Different licences | `/usr/share/doc/*/copyright` |

The Python packages are in `/venv/lib/python3.13/site-packages`. The project uses them without changes. Gate G10 makes the
full list of packages as a CycloneDX file.

## Software in the deployment runner image

| Software | Licence | Changes |
|---|---|---|
| Helm and kubectl | Apache-2.0 | Built from the release source with newer Go libraries. `deploy/runners/Dockerfile` shows each version. |
| GitHub Actions runner | MIT | The image removes the Docker engine and the npm modules |

The scripts in `deploy/` and the tests download other products, for example Kafka, Airflow and Lakekeeper. This project does
not distribute them.
