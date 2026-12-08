# Change log

lsst-tap-service is versioned with [semver](https://semver.org/). Dependencies are updated to the latest available version during each release. Those changes are not noted here explicitly.

Find changes for the upcoming release in the project's [changelog.d](https://github.com/lsst-sqre/lsst-tap-service/tree/main/changelog.d/).

<!-- scriv-insert-here -->

<a id='changelog-3.34.0'></a>

## 3.34.0 (2026-12-08)

### Added

- Add `gcs_signed_results` setting. When it's on, `/results` redirects to a signed GCS URL and inline uploads get a signed URL too, so the result bucket doesn't need to be public.

<a id='changelog-3.33.2'></a>

## 3.33.2 (2026-12-03)

### Changed

- Boolean columns in BigQuery are now only matched against `1` and `0`.

<a id='changelog-3.33.1'></a>
## 3.33.1 (2026-12-02)

### Bug fixes

- Fix position of `QUERY_STATUS=OVERFLOW` INFO (after the `TABLE`) in the VOTable metadata of truncated VOParquet results.

<a id='changelog-3.33.0'></a>
## 3.33.0 (2026-12-01)

### Changed

- Stream inline uploads to storage instead of parsing them

### Bug fixes

- Allow `PI()` in queries, and translate `PI()`, `DEGREES()` and `RADIANS()` for BigQuery, which doesn't have them.
- Fix filtering on boolean columns in BigQuery.

<a id='changelog-3.32.0'></a>
## 3.32.0 (2026-11-09)

### Bug Fixes

- Use ST_DWITHIN for DISTANCE upper bounds in BigQuery queries.
- Use geo_point where available for Distance joins.
- Properly convert to meters when using Distance join and comparing against a column radius (not a fixed number).

<a id='changelog-3.31.0'></a>
## 3.31.0 (2026-11-06)

### Bug fixes

- Shorten Qserv upload database and table names that would go over Qserv's 56 character limit.

<a id='changelog-3.30.0'></a>
## 3.30.0 (2026-10-30)

### Added

- Add `tap.maxUploadSize` to set the maximum size in bytes of an uploaded table. It defaults to 32 MiB and is also advertised as the `uploadLimit` in the capabilities.

<a id='changelog-3.29.0'></a>
## 3.29.0 (2026-10-26)

### Added

- Support table uploads on the BigQuery backend. Uploaded tables are written to GCS with a BigQuery schema and loaded by the worker into the dataset set by `tap.bigquery.upload.project` and `tap.bigquery.upload.dataset`.
- Add `gcs_upload_bucket` (or `GCS_UPLOAD_BUCKET`) to write uploaded tables to their own bucket. It defaults to the result bucket.
- Support a radius from a column or expression in BigQuery `CIRCLE`, e.g. `CIRCLE('ICRS', u.ra, u.dec, u.radius)`

### Changed

- Spatial queries on BigQuery only use `geo_point` for tables listed in `tap.bigquery.geoPointTables` (default: DiaObject, DiaSource and DiaForcedSource in `tap.bigquery.schema`). Other tables, including uploaded tables, build the point from their own columns.

<a id='changelog-3.28.0'></a>
## 3.28.0 (2026-09-25)

### Changed

- Log job lifecycle as structured JSON with a severity, an event field and the job ID in the message, so logs are parsed properly in Google Cloud Logging
- Every job now logs how it ended (finished, failed or aborted), with timings and backend details like the execution ID and query time
- Stack traces are kept on a single log line, and upload progress logs moved to debug

<a id='changelog-3.27.0'></a>
## 3.27.0 (2026-09-22)

### Added

- Add ADQL Query to Kafka job-run event

## Changed

- Allow table mappings to be updated dynamically via phalanx configuration

<a id='changelog-3.26.0'></a>
## 3.26.0 (2026-09-08)

### Removed

- `jdbc/qservuser` datasource: Qserv queries run in qserv-kafka, not in this service.
- `src/intTest`: hadn't compiled or run since 2018 and was never part of CI.

### Added

- PostgreSQL backend. A single image now serves Postgres, Qserv, or BigQuery, selected by the `BACKEND` environment variable: Postgres over a direct JDBC connection, Qserv and BigQuery via the Kafka bridge.
- `PluginFactory-pg.properties` and `PluginFactory-qserv.properties`, so the deployment selects `PluginFactory-<backend>.properties` for any backend.
- `Backend` enum to read and validate the `BACKEND` variable, and `TapConfig` as the single place service configuration is read.
- `PostgresUploadManager`, which creates `TAP_UPLOAD` tables in the Postgres data database; the Kafka backends still stage uploads to object storage.
- `jdbc/tapschemauser` datasource for `tap_schema` reads, used by both runners.
- `AbstractRubinAdqlQuery`, shared by the Qserv and Postgres ADQL translators.

### Changed

- Source reorganised into domain packages (`config`, `query`, `execution/{direct,kafka}`, `schema`, `storage`, `upload`, `validation`, `logging`, `ws`); the `impl` and `dialect` packages are gone.
- `QueryJobManager` selects a direct thread-pool executor for Postgres or the Kafka executor for Qserv and BigQuery.
- `KafkaContextListener` skips Kafka setup for Postgres, and now fails startup on a Kafka misconfiguration instead of logging and continuing.
- `RubinTapSchemaDAO` advertises the Qserv and SciSQL functions only for the Qserv backend.
- Renamed `RubinQueryRunner` to `KafkaQueryRunner`, dropped the `Impl` suffix from the ADQL classes, and renamed `MaxRecValidatorImpl` and `RubinUploadManagerImpl` to `RubinMaxRecValidator` and `RubinUploadManager`.
- `jdbc/tapuser` is sized from `tap.maxActive` instead of an unset property, so the Postgres query pool is actually configured.
- Updated `web.xml` and the `PluginFactory` files for the new packages.

<a id='changelog-3.25.0'></a>
## 3.25.0 (2026-08-27)

### Fixed

- Always send through the content type to the result signed URLs
- Correct the content type to add the serialization, matching what qserv-kafka uses

<a id='changelog-3.24.0'></a>
## 3.24.0 (2026-08-21)

### Changed

- Point in Circle added as a pattern that triggers uploaded table partitioning

<a id='changelog-3.23.0'></a>
## 3.23.0 (2026-08-20)

### Fixed

- Correctly handle unqualified column references for upload table queries

<a id='changelog-3.22.0'></a>
## 3.22.0 (2026-08-04)

### Added

- Add jobInfo to UWS job metadata that includes progress information

### Changed

- Forward UWS execution duration to qserv-kafka and make timeout & URL expiration limits configurable via system properties

<a id='changelog-3.21.0'></a>
## 3.21.0 (2026-07-28)

### Added

- QServAdqlQueryImpl.java reads `tap.table.mappings` (comma-separated `visible:backend` pairs, where `visible` is the Felis/TAP_SCHEMA table name that appears in user queries and `backend` is the true Qserv table name) and additively feeds it into the existing TAP_SCHEMA mappings.

### Changed

- Add execid prefx to UWS output for qserv executionID

### Fixed

- Fix bug in BigQuery translator when query includes a HAVING COUNT(*) > .. expression

<a id='changelog-3.20.0'></a>
## 3.20.0 (2026-07-15)

### Added

- Add optional ucd map parameter, used for the Conesearch service to pass a flag so that we generate UCD not UCD1+ values

## Changed

- Enable partitioning user uploaded table automatically (fk match or scisql search)

<a id='changelog-3.19.0'></a>
## 3.19.0 (2026-06-23)

### Changed

- Change UWS initialization to check table existence rather than just the UWS schema 
- Upgrade dependencies

<a id='changelog-3.18.0'></a>
## 3.18.0 (2026-06-04)

### Changed

- Add support for optionally advertising VOParquet as an available format

<a id='changelog-3.17.0'></a>
## 3.17.0 (2026-04-01)

### Changed

- Enable setting output limit for TAP capabilities per environment
- Upgrade base cadc-tomcat image to 1.6

<a id='changelog-3.16.0'></a>
## 3.16.0 (2026-03-18)

### Changed

- Upgrade uws dependencies

<a id='changelog-3.15.0'></a>
## 3.15.0 (2026-02-09)

### New features

- Add BigQuery TAP implementation

### Changed

- Change consumer group ID to be configurable via env vars
- Change progress handling based on change to qserv-kafka event model restructuring

<a id='changelog-3.14.0'></a>
## 3.14.0 (2026-02-05)

### Changed

- Add retry mechanism for table uploads

<a id='changelog-3.13.0'></a>
## 3.13.0 (2026-02-04)

### Changed

- Improve logging
- Upgrade gcs library to version 2.36+
- Fix stream handling (proper close / flush order)
- Remove vosi and and rest info logging

<a id='changelog-3.12.0'></a>
## 3.12.0 (2026-01-13)

### Changed

- Separate context configuration to allow separate tapadm and tapuser connections

<a id='changelog-3.11.0'></a>
## 3.11.0 (2025-11-24)

### Changed

- Ungrade dependencies

### Fixed

- Add fix for VOTableField upstream change

<a id='changelog-3.10.2'></a>
## 3.10.2 (2025-11-20)
	
### Changed

- Removed avro dependencies which are no longer needed
- Add gradle wrapper to ensure we are always using gradle version 8.5 in our builds

### Fixed

- Add check for JobStatus change to ensure we dont change from aborted to completed"

<a id='changelog-3.10.1'></a>
## 3.10.1 (2025-10-31)

### Changed

- Remove jobID suffix from uploaded table name

- Added registry dependency to gradle configuration

<a id='changelog-3.10.0'></a>
## 3.10.0 (2025-09-30)

### Added

- Capability of generating S3 signed URLs #176

### Changed

- Change Kafka connection to use certs instead of user/pass #177

- Change Dockerfile and scripts so that container is created as read-only

- Fix capabilities so that we only advertise votable/binary2 as the output format

<a id='changelog-3.9.2'></a>
##  3.9.2 (2025-09-10)

- Remove encoding for bucket in ResultServlet

<a id='changelog-3.9.1'></a>
##  3.9.1 (2025-09-10)

### Fixed

- Change Result URL generation for async TAP queries to be consistent between GCS and S3

<a id='changelog-3.9.0'></a>
##  3.9.0 (2025-09-09)

### Changed

- Read Kafka boostrap server from env variable

<a id='changelog-3.8.0'></a>
##  3.8.0 (2025-09-08)

### Added

- Capability of generating S3 signed URLs #176

### Changed

- Redirect Servlet generates redirected URL using GCS URL and bucket

- Change Kafka connection to use certs instead of user/pass #177

<a id='changelog-3.7.0'></a>
##  3.7.0 (2025-09-02)

### Changed

- Changed logging for KafkaJobExecutor and Status updater to use new TAPLogger class to log as JSon

<a id='changelog-3.6.0'></a>
## 3.6.0 (2025-08-06)

### Changed

- Create new database for each upload job

<a id='changelog-3.5.0'></a>
## 3.5.0 (2025-08-01)

### Changed

- Replace dashes with underscores in usernames used for uploads 

- Add support for unicodeChar for uploaded tables 

- Upgrade cadc-gms library to 1.0.17 

<a id='changelog-3.4.3'></a>
## 3.4.3 (2025-07-15)

### Changed

- Change dashes to underscores in user database name for uploaded tables

<a id='changelog-3.4.2'></a>
## 3.4.2 (2025-07-10)

### Changed

- DM-51772: Upgrade cadc-adql to version 1.16.0 which restricts use of LIMIT in ADQL queries

<a id='changelog-3.4.1'></a>
## 3.4.1 (2025-07-08)

### Changed

- DM-51737: Upgrade cadc-adql to version 1.15.0 which fixes issue where maxrec and limit don't work together

<a id='changelog-3.4.0'></a>
## 3.4.0 (2025-07-03)

### Changed

- DM-51713: Fix upload field type conversion

<a id='changelog-3.3.1'></a>
## 3.3.1 (2025-06-26)

### Changed

- DM-51583: Change default timeout for sync queries to 60 seconds

<a id='changelog-3.3.0'></a>
## 3.3.0 (2025-06-26)

### Changed

- DM-51561: Change sync timeout to return a 200 with a VOTable Error instead of the 503 with retry-after

<a id='changelog-3.2.0'></a>
## 3.2.0 (2025-06-18)

### Changed

- DM-51463: Fix issue with binary2 uploaded table appearing empty by @stvoutsin in #150
- Fixes issue with binary2 uploaded table appearing empty, by removing deprecated rowlimit-based upload constructor
- Also fixes logging issue, by removing Sentry logging for now
- Update capabilities to show proper file size limit

### Changed

<a id='changelog-3.1.0'></a>
## 3.1.0 (2025-06-17)

### Changed

- DM-51382 Make URL Rewriting optional, read urlRewriteRules from env by @stvoutsin in #149
- Read URL_REWRITE_RULES from env and use to determine whether a table-column needs to be formatted/rewritten.
- Fix some formatting issues
- Reduce logging
- Remove upstream patch classes
- Upgrade uws uws-server and cadc-rest libraries

<a id='changelog-3.0.0'></a>
## 3.0.0 (2025-06-12)

### Changed

- Enable Kafka based TAP Service

<a id='changelog-2.13.1'></a>
## 2.13.1 (2025-04-16)

### Changed

- TableServlet now uses RestServlet

### Added

- Added tapadm resource in context

<a id='changelog-2.13.0'></a>
## 2.13.0 (2025-04-14)

### Changed

- Remove unneeded implementations (Registry implementation, now fixed in cadc-reg 1.4.3). (To address bug where we send out requests to the cadc reg)
- Remove JobDAO and CachingFile implementations (JobDAO bug has been fixed, and these were retained here because of the log4j checkpoint bug, i.e. getting checkpoint logs due to log4j conflicts)
- Fix log4j / log4j2 issues (cadc-util imports the log4j2 apis so we don't need to add the dependency). We just include the log4j2 configuration here


<a id='changelog-2.12.0'></a>
## 2.12.0 (2025-04-04)

### Changed

- Upgrade cadc packaged

### Removed

- Removed ALMATableServlet and MaxRecValidatorImpl implementations

<a id='changelog-2.11.0'></a>
## 2.11.0 (2025-02-27)


### Added

- log4j xml config required by cadc-log package

### Changed

- Configure logging for both log4j (cadc-log) and log4j2 needed for Sentry

- Don't log user errors in Sentry

<a id='changelog-2.10.0'></a>
## 2.10.0 (2025-02-26)

### Changed

- Use cadc-adql version 1.1.4
- Upgrade to jre 11

<a id='changelog-2.9.0'></a>
## 2.9.0 (2025-02-20)

### Added

- Enable Sentry error logging and tracing for the Query Runner

<a id='changelog-2.8.0'></a>
## 2.8.0 (2025-02-19)

### Added

- New /reg endpoint for service resource-caps. Removes dependency on external ws by cadc

### Fixed

- Fix Rubin Table writes to work with newer version of cadc-dali

<a id='changelog-2.7.0'></a>
## 2.7.0 (2025-02-05)

### Added

- ResultSetWriter class, used to write out Binary2 VOTable serialization

### Changed

- Added new Binary2 VOTable serialization, make default. Retain tabledata as an optional format

### Fixed

- Correctly print field metadata

<a id='changelog-2.6.0'></a>
## 2.6.0 (2025-01-30)

### Added

- JobDAO class from opencadc adapted to fix issue with LAST param in joblist

### Fixed

- Fixed broken maven build, remove unneeded repository info

<a id='changelog-2.5.0'></a>
## 2.5.0 (2024-11-01)

### Removed

- Update jcenter repo (obsolete)
- Remove  restlet jar

- Removed deprecated AuthenticatorImpl class

### Changed

- Removed extra spaces from dockerfile to adhere to best practices

- Updated version of gms to >=1.0.14

### Fixed

- docker-compose.yml to get updated CATALINA_OPTS required to run local TAP service instance

- Label warning in Docker build

<a id='changelog-2.4.7'></a>
## 2.4.7 (2024-07-31)

### Changed

- Revert uws connection pool settings to release 2.3.0

<a id='changelog-2.4.6'></a>
## 2.4.6 (2024-07-30)

### Changed

- Added some cadc packages to log control & add missing header to log4j

<a id='changelog-2.4.5'></a>
## 2.4.5 (2024-07-24)

### Changed

- Changed QueryJobManager to use the IdentityManager available via the AuthenticationUtil class (OpenID in our case)
- Added deprecated AuthenticatorImpl, this is only useful in case this version of TAP is used with the old Auth params/implementations (Unlikely)
- Upgrade version of uws-server to 1.2.21

<a id='changelog-2.4.4'></a>
## 2.4.4 (2024-07-23)

### Changed

- Changed /tables endpoint accessURL to base, this allows us to add the 'lsst-token' to /tables as the security method

<a id='changelog-2.4.3'></a>
## 2.4.3 (2024-07-18)

### Fixed

- Start script now runs as ENTRYPOINT and that triggers the cadc start script.
- Fixes issue where Datalink manifest was not being fetched to /tmp

<a id='changelog-2.4.2'></a>
## 2.4.2 (2024-07-15)

### Changed

- Remove unneeded cadc-libs

### Fixed

- Conflict between stilts & dali packages

<a id='changelog-2.4.1'></a>
## 2.4.1 (2024-07-15)

### Changed

- Changed scriv settings to match tap-postgres
- Remove unneeded cadc dependencies (issue with dali/stilts conflict)
- Upgrade log4j (Log4j vulnerability)

<a id='changelog-2.4.0'></a>
# 2.4.0 (2024-06-28)

### Fixed

- Fixed Capabilities handling. Use new CapGetAction & CapInitAction, modified by getting pathPrefix from ENV property

## Other Changes

- Change result handling, to use a redirect servlet. Addresses issue with async failing due to auth header propagation with clients like pyvo, topcat

<a id='changelog-2.3.1'></a>
# 2.3.1 (2024-06-18)

## Other Changes

- Upgrade mysql-connector to 8.4.0

<a id='changelog-2.3.0'></a>
# 2.3.0 (2024-06-11)

## New features

- Added UWSInitAction class to initialise a UWS database
- Added scriv changelogs

## Other Changes

- Changed the build.gradle to use fixed version of the latest cadc libs
- Changed Dockerfile for lsst-tap-service to use cadc-tomcat base image
- Deprecated AuthenticatorImpl class

## Bug Fixes

- Fixed capabilities output (securityMethods)
