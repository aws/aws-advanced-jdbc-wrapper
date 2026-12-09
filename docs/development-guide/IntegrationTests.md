# Integration Tests

### Prerequisites

- Docker Desktop:
    - [Docker Desktop for Mac](https://docs.docker.com/desktop/install/mac-install/)
    - [Docker Desktop for Windows](https://docs.docker.com/desktop/install/windows-install/)
- [Environment variables](#Environment-Variables)

##### Aurora Test Requirements
- An AWS account with:
    - RDS permissions
    - EC2 permissions so integration tests can add the current IP address in the Aurora cluster's EC2 security group.
    - For more information, see: [Setting Up for Amazon RDS User Guide](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/CHAP_SettingUp.html).

- An available Aurora PostgreSQL or MySQL DB cluster is required if you're running the tests against an existing DB cluster.

### Aurora Integration Tests

The Aurora integration tests are focused on testing connection strings and failover capabilities of any driver.
The tests are run in Docker but make a connection to test against an Aurora cluster.
PostgreSQL and MySQL tests are currently supported.

### Standard Integration Tests

These integration tests are focused on testing connection strings against a local database inside a Docker container.
PostgreSQL and MySQL tests are currently supported.

### Environment Variables

If the environment variable `REUSE_RDS_DB` is set to true, the integration tests will use the existing cluster defined by your environment variables. Otherwise, the integration tests will create a new Aurora cluster and then delete it automatically when the tests are done. Note that you will need a valid Docker environment to run any of the integration tests because they are run using a Docker environment as a host. The appropriate Docker containers will be created automatically when you run the tests, so you will not need to execute any Docker commands manually.

>**Note:** if you are running tests against an existing cluster, the tests will only run against the Aurora database engine of that cluster. For example, if you specify a MySQL cluster using the environment variables, only the MySQL tests will be run even if you pick test-all-aurora as the task. To run against Postgres instead, you will need to change your environment variables

| Environment Variable Name | Required | Description                                                                                                                                                                                                      | Example Value                                |
|---------------------------|----------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `DB_USERNAME`             | Yes      | The username to access the database.                                                                                                                                                                             | `admin`                                      |
| `DB_PASSWORD`             | Yes      | The database cluster password.                                                                                                                                                                                   | `password`                                   |
| `DB_DATABASE_NAME`        | No       | Name of the database that will be used by the tests. The default database name is test.                                                                                                                          | `test_db_name`                               |
| `RDS_DB_NAME`             | Yes      | The database identifier for your Aurora or RDS cluster. Must be a unique value to avoid conflicting with existing clusters.                                                                                      | `db-identifier`                              |
| `RDS_DB_DOMAIN`           | No       | The existing database connection suffix. Use this variable to run against an existing database.                                                                                                                  | `XYZ.us-east-2.rds.amazonaws.com`            |
| `IAM_USER`                | No       | User within the database that is identified with AWSAuthenticationPlugin. This is used for AWS IAM Authentication and is optional                                                                                | `example_user_name`                          |
| `AWS_ACCESS_KEY_ID`       | Yes      | An AWS access key associated with an IAM user or role with RDS permissions.                                                                                                                                      | `ASIAIOSFODNN7EXAMPLE`                       |
| `AWS_SECRET_ACCESS_KEY`   | Yes      | The secret key associated with the provided AWS_ACCESS_KEY_ID.                                                                                                                                                   | `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`   |
| `AWS_SESSION_TOKEN`       | No       | AWS Session Token for CLI, SDK, & API access. This value is for MFA credentials only. See: [temporary AWS credentials](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_credentials_temp_use-resources.html). | `AQoDYXdzEJr...<remainder of session token>` |                                          |
| `REUSE_RDS_DB`            | Yes      | Set to true if you would like to use an existing cluster for your tests.                                                                                                                                         | `false`                                      |
| `RDS_DB_REGION`           | Yes      | The database region.                                                                                                                                                                                             | `us-east-2`                                  |
| `MYSQL_VERSION`           | No       | The Aurora MySQL engine version for a new cluster: `latest`, `default`, or an engine version. | `latest` |
| `PG_VERSION`              | No       | The Aurora PostgreSQL engine version for a new cluster: `latest`, `default`, or an engine version, for example `15.4`. | `15.4` |
| `SKIP_IP_AUTHORIZATION`   | No       | Set to true to stop the tests from adding and revoking the runner's IP address in the region's default security group. Whatever runs the tests then has to authorize that address itself, for example a CI step in each test job that adds the rule, and a final job that removes it after all test jobs finish. Use it when several test jobs share an egress address, where one job's rule would be revoked while other jobs still need it. | `false`                                      |

### Running the Integration Tests

To run the integration tests, you can select from a number of tasks:
- `test-all-environments`: run all Aurora and standard database tests
- `test-all-docker`: run all standard database tests
- `test-all-aurora`: run all Aurora tests
- `debug-all-environments`: debug all Aurora and standard database tests
- `debug-all-docker`: debug all standard database tests
- `debug-all-aurora`: debug all Aurora tests

For example, to run all integration tests, you can use the following commands:

macOS:
```bash
./gradlew --no-parallel --no-daemon test-all-environments
```

Windows:
```bash
cmd /c ./gradlew --no-parallel --no-daemon test-all-environments
```

Test results can be found at `wrapper/build/report/index.html`.

#### KMS Encryption Plugin Tests

The `test-kms-encryption-docker` task runs the KMS encryption plugin integration tests, including the data key
rotation tests in `KmsKeyRotationIntegrationTest` and the master key allow-list tests in `KmsAllowListIntegrationTest`,
against standard PostgreSQL and MySQL databases in Docker. These
tests call AWS KMS, so the following environment variables are required:
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`.
- `KMS_KEY_ID`: the ARN of a symmetric KMS key. The tests take the region from the ARN.
- `KMS_KEY_ID_2` (optional): a second KMS key in the same region. Without it, the test that rotates a column to a new
  master key is skipped.

The credentials need `kms:GenerateDataKey` and `kms:Decrypt` on the key or keys. The tests never create or delete KMS
keys.

```bash
./gradlew --no-parallel --no-daemon :aws-advanced-jdbc-wrapper:test-kms-encryption-docker
```

### Splitting a Test Run Across Several Machines (Sharding)

A full Aurora run takes hours because every test executes serially against a single cluster. The
scheduled CI workflows therefore split the work: each job pins itself to one test environment and
runs one *shard* of the integration test classes against its own database cluster.

Two system properties control this:

| System Property     | Default | Description                                                                 |
|---------------------|---------|-----------------------------------------------------------------------------|
| `test-shard-count`  | `1`     | Number of shards the integration test classes are divided into.              |
| `test-shard-index`  | `1`     | Which shard this run executes. 1-based, must be in `[1, test-shard-count]`.  |

The default of shard 1 of 1 runs every test class, so local runs and non-sharded workflows behave
exactly as before.

```bash
./gradlew --no-parallel --no-daemon test-all-pg-aurora \
  -Dtest-shard-index=2 -Dtest-shard-count=4
```

Sharding only selects *test classes*. Which environments are exercised (deployment, engine,
instance count) is still controlled separately by the `test-no-*` properties, so a sharded CI job
usually combines both, for example `-Dtest-no-instances-1=true -Dtest-shard-index=2
-Dtest-shard-count=4`.

Notes for maintainers:

- The shard split is computed in `wrapper/src/test/build.gradle.kts`. The list of classes is read
  from the compiled classes under `integration.container.tests`, so a newly added test class is
  automatically picked up by exactly one shard - no workflow change is needed.
- A `testClassWeightsSeconds` table in that file records the approximate cost of each class and is
  used only to keep shards evenly sized. A missing or stale entry costs some balance but can never
  drop coverage. Update it when a class's runtime changes substantially.
- Any class under `integration.container.tests` that neither ends in `Test`/`Tests` nor appears in
  `nonTestHelperClasses` fails the build rather than being silently left out of every shard.
- Running all shards of a group covers exactly the same classes as one unsharded run.

If you encounter unexplained build issues/errors, or after major project structure changes, try running the following to perform a clean build:

macOS:
```bash
./gradlew clean
```

Windows:
```bash
cmd /c ./gradlew clean
```
