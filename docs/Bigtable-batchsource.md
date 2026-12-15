# Google Cloud Bigtable Source

Description
-----------
This source reads data from Google Cloud Bigtable.
Cloud Bigtable is Google's NoSQL Big Data database service. 
It's the same database that powers many core Google services, including Search, Analytics, Maps, and Gmail.

Credentials
-----------
If the plugin is run on a Google Cloud Dataproc cluster, the service account key does not need to be
provided and can be set to 'auto-detect'.
Credentials will be automatically read from the cluster environment.

If the plugin is not run on a Dataproc cluster, the path to a service account key must be provided.
The service account key can be found on the Dashboard in the Cloud Platform Console.
Make sure the account key has permission to access Bigtable.
The service account key file needs to be available on every node in your cluster and
must be readable by all users running the job.

Properties
----------
**Reference Name:** Name used to uniquely identify this source for lineage, annotating metadata, etc.

**Project ID**: Google Cloud Project ID, which uniquely identifies a project.
It can be found on the Dashboard in the Google Cloud Platform Console.

**Instance ID**: Google Cloud Bigtable instance ID.

**Table**: Database table name.

**Key Alias**: Name of the field for row key.

**Column Mappings**: Mappings from Bigtable column name to record field. 
Column names must be formatted as 'family:qualifier'.

**Bigtable Options**: Additional connection properties for Bigtable.
Supported client tuning properties are listed at https://cloud.google.com/bigtable/docs/hbase-client/javadoc/constant-values.
For security, the following properties and values are restricted:
* **Blocked keys and prefixes**: `google.bigtable.auth.*`, `google.bigtable.emulator.endpoint.host`, `google.bigtable.use.plaintext.negotiation`, `hbase.mapred.output.*`, `hbase.client.connection.impl`, `hbase.client.async.connection.impl`, `hbase.client.registry.impl`, `hbase.client.userprovider.class`, `hbase.mapreduce.tableoutputformat.output.committer.class`, `hbase.security.*`, `hadoop.security.*`, `fs.gs.*`, and reserved GCS/Hadoop filesystem properties.
* **Restricted endpoint values**: `google.bigtable.endpoint.host` and `google.bigtable.admin.endpoint.host` must be valid `*.googleapis.com` hostnames (for example `bigtable.googleapis.com` or Private Service Connect `*.p.googleapis.com` endpoints); `google.bigtable.endpoint.port` must be `443`; `google.bigtable.jwt.audience` must be a valid `https://*.googleapis.com/` URL.
* **Variable substitution**: Option values cannot contain Hadoop variable substitution syntax (`${...}`).

**Scan Row Start**: Scan start row.

**Scan Row Stop**: Scan stop row.

**Scan Time Range Start**: Starting timestamp used to filter columns. Inclusive.

**Scan Time Range Stop**: Ending timestamp used to filter columns. Exclusive.

**Service Account**  - service account key used for authorization
* **File Path**: Path on the local file system of the service account key used for
authorization. Can be set to 'auto-detect' when running on a Dataproc cluster.
When running on other clusters, the file must be present on every node in the cluster.
* **JSON**: Contents of the service account JSON file.

**Schema**: Specifies the schema that has to be output. 
Only columns defined in schema will be included into output record.

**onError**: Strategy used to handle errors during transformation of a text entry to record. Possible values are:
- **Skip error** - Ignores erroneous records.
- **Fail Pipeline** - Fails pipeline due to erroneous record.
