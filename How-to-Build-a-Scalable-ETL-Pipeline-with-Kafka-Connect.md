[How to Build a Scalable ETL Pipeline with Kafka Connect](http://www.confluent.io/blog/how-to-build-a-scalable-etl-pipeline-with-kafka-connect)

 [Apache Kafka](https://kafka.apache.org/) is a high-throughput distributed message system that is being adopted by hundreds of companies to manage their real-time data. Companies use Kafka for many applications (real time stream processing, data synchronization, messaging, and more), but one of the most popular applications is ETL pipelines. Kafka is a perfect tool for building data pipelines: it's reliable, scalable, and efficient.

Until recently, building pipelines with Kafka has required significant effort: each system you wanted to connect to Kafka required either custom code or a different tool, each new tool used a different set of configurations, might assume different data formats, and used different approaches to management and monitoring. Data pipelines built from this hodgepodge of tools are brittle and difficult to manage. 

[Kafka Connect](http://docs.confluent.io/2.0.0/connect/index.html) is designed to make it easier to build large scale, real-time data pipelines by standardizing how you move data into and out of Kafka. You can use Kafka connectors to read from or write to external systems, manage data flow, and scale the system—all without writing new code. Kafka Connect manages all the common problems in connecting with other systems (scalability, fault tolerance, configuration, and management), allowing each connector to focus only on how to best copy data between its target system and Kafka. Kafka Connect can ingest entire databases or collect metrics from all your application servers into Kafka topics, making the data available for stream processing with low latency. An export connector can deliver data from Kafka topics into secondary indexes like Elasticsearch or into batch systems such as Hadoop for offline analysis.

[Confluent Platform](http://www.confluent.io/product) now ships with Kafka Connect and includes three connectors: one for moving files, a JDBC connector for SQL databases, and an HDFS connector for Hadoop (including Hive). Both the JDBC and HDFS connector offer useful features for you to easily build ETL pipelines.

<span style="font-weight: 400;">The JDBC connector allows you to import data from any relational database with a JDBC driver (such as MySQL, Oracle, or SQL Server)</span> <span style="font-weight: 400;">into Kafka. By using JDBC, this connector can support a wide variety of databases without requiring custom code for each one.</span>

Data is loaded by periodically executing a SQL query and creating an output record for each row in the result set. By default, all tables in a database are copied, each to its own output topic, making it easy to ingest entire databases into Kafka. The database is monitored for new or deleted tables and adapts automatically. When copying data from a table, the connector can load only new or modified rows by specifying which columns should be used to detect changes. 

The HDFS connector allows you to export data from Kafka topics to HDFS files in a variety of formats and integrates with Hive to make data immediately available for querying with HiveQL.

The HDFS connector consumes data continuously from Kafka and writes it to HDFS. The data from each Kafka topic can be partitioned in a variety of ways and is divided into chunks. Each chunk of data is represented as an HDFS file with topic, Kafka partition, and the chunk’s start and end offsets in the filename. If no partitioning is specified, the default partitioner simply organizes data by the Kafka topic and partition. The size of each data chunk can be controlled by the number of records, the amount of time spent writing the file, and schema compatibility.

The HDFS connector can optionally integrate with Hive. When enabled, the connector automatically creates an external Hive partitioned table for each Kafka topic and updates the table according to the available data in HDFS.

In this blog, we’ll demonstrate how to use Kafka Connect, together with the JDBC and HDFS connectors, to build a scalable data pipeline. We will also demonstrate some useful features of the JDBC and HDFS connectors, such as database change capture, schema migration, and custom partitioning.

## Building a Scalable ETL Pipeline in 30 Minutes

![Kafka simple data pipeline](//cdn2.hubspot.net/hub/540072/hubfs/connect-mysql-hdfs.png?t=1463089492724&width=580&height=349 "connect-mysql-hdfs.png")

To demonstrate Kafka Connect, we’ll build a simple data pipeline tying together a few common systems: MySQL → Kafka → HDFS → Hive.  The pipeline captures changes from the database and loads the change history into the data warehouse, in this case Hive.

<span style="font-weight: 400;">In the MySQL database, we have a</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table which stores the current state of user profiles. In addition to common user profile information, the</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table has a unique</span> `<span style="font-weight: 400;">id</span>` <span style="font-weight: 400;">column and a</span> `<span style="font-weight: 400;">modified</span> `<span style="font-weight: 400;">column which stores the timestamp of the most recent user profile change. </span>

<span style="font-weight: 400;">We simulate user profile changes by updating the corresponding entry in the</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table. The JDBC Kafka connector will automatically capture those user profile changes and write each as an event to Kafka. Then, the HDFS Kafka connector will write those events to files in HDFS. The data that ultimately ends up in Hadoop will be the edit history of user profiles, ready for analysis using Hive or Spark. </span>

<span style="font-weight: 400;">To help bootstrap the environment required to try this example for yourself, we’ve created a</span> [<span style="font-weight: 400;">virtual machine</span>](https://s3-us-west-2.amazonaws.com/confluent-files/kafka_connect_blog.ova) <span style="font-weight: 400;">you can use to follow along with the example in this post and a</span> [<span style="font-weight: 400;">repository</span>](https://github.com/confluentinc/kafka-connect-blog) <span style="font-weight: 400;">with the source code and Vagrant scripts. Both include Confluent Platform 2.0, Apache Hadoop and Apache Hive.</span>

## **Getting Started**

<span style="font-weight: 400;">You can either use the prebuilt virtual machine or Vagrant to run the demo. We provide instructions on how to get started with both.</span>

### **Prebuilt Virtual Machine**

<span style="font-weight: 400;">To use the prebuilt virtual machine, you need to have Virtualbox or VMware installed. In Virtualbox, use File->Import Appliance to import the pre-built virtual machine. </span>Once the virtual machine is started, login to the virtual machine with username `<span style="font-weight: 400;">vagrant</span> `<span style="font-weight: 400;">and</span> <span style="font-weight: 400;">password</span> `<span style="font-weight: 400;">vagrant</span>`<span style="font-weight: 400;">.</span>

### **Vagrant**

<span style="font-weight: 400;">To use Vagrant, make sure you have vagrant installed. You can download and install Vagrant at</span> [<span style="font-weight: 400;">https://www.vagrantup.com</span>](https://www.vagrantup.com)<span style="font-weight: 400;">.</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ git clone [https://github.com/confluentinc/kafka-connect-blog](https://github.com/confluentinc/kafka-connect-blog)  
$ cd kafka-connect-blog  
$ vagrant up</span></pre>

<span style="font-weight: 400;">Once Vagrant finishes starting up the virtual machine, you can login into the virtual machine using:</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ vagrant ssh</span></pre>

<span style="font-weight: 400;">In what follows, all the commands are running in the virtual machine. If you’re comfortable with tools such as</span> `<span style="font-weight: 400;">screen</span>` <span style="font-weight: 400;">or</span> `<span style="font-weight: 400;">tmux</span>`<span style="font-weight: 400;">, you may find them helpful to have multiple terminals open for different steps.</span>

### Environment Setup

<span style="font-weight: 400;">In the virtual machine, first run</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ ./setup.sh</span></pre>

<span style="font-weight: 400;">The</span> `<span style="font-weight: 400;">setup.sh</span>` <span style="font-weight: 400;">script accomplishes the following things:</span>

1.  <span style="font-weight: 400;">Download and install MySQL server.  The install script also starts the MySQL server.</span>
2.  <span style="font-weight: 400;">Download the MySQL JDBC driver. The MySQL JDBC driver will be used by the Hive metastore and the Kafka Connect JDBC connector.</span>
3.  <span style="font-weight: 400;">Configure the Hive Metastore using the MySQL database.</span>

<span style="font-weight: 400;">Then start necessary services:</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ ./start.sh</span></pre>

<span style="font-weight: 400;">The</span> `<span style="font-weight: 400;">start.sh</span>` <span style="font-weight: 400;">script accomplishes the following things:</span>

1.  <span style="font-weight: 400;">Start necessary services for Kafka Connect. As Kafka Connect uses Kafka to transfer data, we need to start Kafka. Also, the data written in HDFS is in Avro format, so we need the Schema Registry running to store the Avro schemas for the data.</span>
2.  <span style="font-weight: 400;">Start Hadoop. We have a single node HDFS cluster running at</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">hdfs://localhost:9000</span>`</span>
3.  <span style="font-weight: 400;">Start the Hive metastore. We use the MySQL database as the storage for the Hive metastore. The URI of the Hive metastore is</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">thrift://localhost:9083</span>`</span>

### Data Preparation

<span style="font-weight: 400;">Now we need to create some data in the MySQL database.  We will create a</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table to represent the user profiles. The autoincrement</span> `<span style="font-weight: 400;">id</span>` <span style="font-weight: 400;">column is the primary key and the</span> `<span style="font-weight: 400;">modified</span>` <span style="font-weight: 400;">column saves the timestamp of the most recent update of each user profile. The</span> `<span style="font-weight: 400;">modified</span> `<span style="font-weight: 400;">column will be filled with the current timestamp if we omit the value during insert.</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ mysql -u root --password="mypassword"  
mysql> CREATE DATABASE demo;  
mysql> USE demo;  
mysql> CREATE TABLE users (  
    ->   id serial NOT NULL PRIMARY KEY,  
    ->   name varchar(100),  
    ->   email varchar(200),  
    ->   department varchar(200),  
    ->   modified timestamp default CURRENT_TIMESTAMP NOT NULL,  
    ->   INDEX `modified_index` (`modified`)  
    -> );  
mysql> INSERT INTO users (name, email, department) VALUES ('alice', 'alice@abc.com', 'engineering');  
mysql> INSERT INTO users (name, email, department) VALUES ('bob', 'bob@abc.com', 'sales');  
mysql> exit; </span></pre>

### Using Kafka Connect to Ingest Data

<span style="font-weight: 400;">Now we start Kafka Connect to ingest data from the MySQL database to Kafka then to HDFS. Note that data of the MySQL database will remain in Kafka after ingesting to HDFS and thus can be exported to other systems such as Cassandra, ElasticSearch, etc.</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ connect-standalone /mnt/etc/connect-avro-standalone.properties \  
    /mnt/etc/mysql.properties /mnt/etc/hdfs.properties &</span></pre>

<span style="font-weight: 400;">We’ll discuss the details of these properties files in more detail below, but the above command starts Kafka Connect with two connectors, one JDBC connector to import data from MySQL and one HDFS connector to export data from Kafka.</span> <span style="font-weight: 400;">You should see that the process starts up, logs some messages, and then exports data from Kafka to HDFS.</span> <span style="font-weight: 400;">The JDBC connector creates a Kafka topic with the name</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">test_jdbc_users</span>`</span><span style="font-weight: 400;">. The HDFS connector reads data from</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">test_jdbc_users</span>`</span> <span style="font-weight: 400;">and writes data to HDFS under</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">/topics/test_jdbc_users</span>`</span> <span style="font-weight: 400;">and creates a Hive external table with name</span> <span style="font-weight: 400; font-size: 12px;">`test_jdbc_users`.</span>

<span style="font-weight: 400;">Once the connector finishes ingesting data to HDFS, check that the data is available in HDFS using Hive:</span>

<pre><span style="font-size: 12px;"><span style="font-weight: 400;">$ hive  
hive> SHOW TABLES;  
OK  
test_jdbc_users  
hive> SELECT * FROM test_jdbc_users;  
OK  
1</span> <span style="font-weight: 400;">alice</span> <span style="font-weight: 400;">alice@abc.com</span> <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450305345000  
2</span> <span style="font-weight: 400;">bob</span>   <span style="font-weight: 400;">bob@abc.com</span>   <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450305346000</span></span></pre>

<span style="font-size: 12px;"><span style="font-weight: 400;">Not surprisingly, we have two records in</span> `<span style="font-weight: 400;">test_jdbc_users</span> `<span style="font-weight: 400;">which match the content in the</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table in the MySQL database.  </span></span>

<span style="font-weight: 400;">One notable thing is that in the demo, we configured the HDFS connector to use the</span> `<span style="font-weight: 400;">FieldPartitioner</span>`<span style="font-weight: 400;">. The related configurations for field partitioning in the HDFS connector are listed in the following table:</span>

<table>

<tbody>

<tr>

<td>

`<span style="font-weight: 400;">partitioner.class</span>`

</td>

<td>

<span style="font-weight: 400;">Specifies the partitioner to use when writing data to HDFS. In the demo,</span> <span style="font-weight: 400;">FieldPartitioner</span> <span style="font-weight: 400;">is used, which partitions the data to different directories according to the value of the partitioning field specified in</span> <span style="font-weight: 400;">partition.field.name</span><span style="font-weight: 400;">.</span>

</td>

</tr>

<tr>

<td>

`<span style="font-weight: 400;">partition.field.name</span>`

</td>

<td>

<span style="font-weight: 400;">Specifies the partition field.</span>

</td>

</tr>

</tbody>

</table>

<span style="font-weight: 400;">In the demo, we used</span> `<span style="font-weight: 400;">department</span>` <span style="font-weight: 400;">as the partition field. To check the data in HDFS are actually partitioned by</span> `<span style="font-weight: 400;">department</span>`<span style="font-weight: 400;">:</span>

<pre><span style="font-weight: 400; font-size: 12px;">$ hadoop fs -ls /topics/test_jdbc_users  
Found 2 items  
drwxr-xr-x   - vagrant supergroup          0 2015-12-16 22:45 /topics/test_jdbc_users/department=engineering  
drwxr-xr-x   - vagrant supergroup          0 2015-12-16 22:45 /topics/test_jdbc_users/department=sales</span></pre>

<span style="font-weight: 400;">We see that under</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">/topics/test_jdbc_users/</span>`</span><span style="font-weight: 400;">, we have two directories and each directory name has the form of</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">department=value</span>`</span><span style="font-weight: 400;">.  The</span> `<span style="font-weight: 400;">value</span>` <span style="font-weight: 400;">part is determined by the</span> `<span style="font-weight: 400;">department</span>` <span style="font-weight: 400;">column in the MySQL</span> `<span style="font-weight: 400;">users</span> `<span style="font-weight: 400;">table.</span>

<span style="font-weight: 400;">The</span><span style="font-size: 12px;">` <span style="font-weight: 400;">mysql.properties</span> `</span><span style="font-weight: 400;">and</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">hdfs.properties</span>`</span> <span style="font-weight: 400;">control the behavior of the JDBC and HDFS connectors respectively. You can find the detailed documentation for the configuration of these connectors at</span> [<span style="font-weight: 400;">http://docs.confluent.io/2.0.0/connect/connect-jdbc/docs/index.html#configuration</span>](http://docs.confluent.io/2.0.0/connect/connect-jdbc/docs/index.html#configuration) <span style="font-weight: 400;">and</span> [<span style="font-weight: 400;">http://docs.confluent.io/2.0.0/connect/connect-hdfs/docs/index.html#configuration</span>](http://docs.confluent.io/2.0.0/connect/connect-hdfs/docs/index.html#configuration)<span style="font-weight: 400;">.</span>

### Database Change Capture

<span style="font-weight: 400;">Next, we demonstrate how the JDBC connector can perform database change capture. The configurations in the JDBC connector to capture changes are as follows:</span>

<table>

<tbody>

<tr>

<td>

`<span style="font-weight: 400;">mode</span>`

</td>

<td>

<span style="font-weight: 400;">Specifies how to capture database changes. In the demo, we combine an incrementing column with a timestamp column and incrementing to capture changes. This is the most robust and accurate mode.  By combining the two, as long as the timestamp is sufficiently granular, each (id, timestamp) tuple will uniquely identify an update to a row. Even if an update fails after partially completing, unprocessed updates will are still correctly detected and delivered when the system recovers.</span>

</td>

</tr>

<tr>

<td>

`<span style="font-weight: 400;">incrementing.column.name</span>`

</td>

<td>

<span style="font-weight: 400;">Specifies the incrementing column. In the demo,  we use the</span> <span style="font-weight: 400;">id</span> <span style="font-weight: 400;">column.</span>

</td>

</tr>

<tr>

<td>

`<span style="font-weight: 400;">timestamp.column.name</span>`

</td>

<td>

<span style="font-weight: 400;">Specifies the timestamp column to be used by the JDBC connector to capture changes of existing rows in tables.</span>

</td>

</tr>

</tbody>

</table>

<span style="font-weight: 400;">In the MySQL</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table, the</span> `<span style="font-weight: 400;">modified</span>` <span style="font-weight: 400;">column stores the timestamp for last modification of a row. We change the user profiles by modifying the</span> `<span style="font-weight: 400;">email</span> `<span style="font-weight: 400;">column and set</span> `<span style="font-weight: 400;">modified</span> `<span style="font-weight: 400;">to current timestamp:</span>

<pre><span style="font-weight: 400; font-size: 12px;">mysql>UPDATE users SET email = 'alice@def.com', modified = CURRENT_TIMESTAMP WHERE name='alice';  
mysql>UPDATE users SET email = 'bob@ghi.com', modified = CURRENT_TIMESTAMP WHERE name='bob';</span></pre>

<span style="font-weight: 400;">The JDBC connector detects that data in the</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table have been changed as the</span> `<span style="font-weight: 400;">modified</span>` <span style="font-weight: 400;"> column have updated values and will fetch modified data from database and copied to Kafka and eventually to HDFS. To verify that the modified data is in HDFS:</span>

<pre><span style="font-size: 12px;"><span style="font-weight: 400;">hive> SELECT * FROM test_jdbc_users;  
OK  
1</span> <span style="font-weight: 400;">alice</span> <span style="font-weight: 400;">alice@abc.com</span> <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450305345000  
1</span> <span style="font-weight: 400;">alice</span> <span style="font-weight: 400;">alice@def.com</span> <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450306396000  
2</span> <span style="font-weight: 400;">bob</span>   <span style="font-weight: 400;">bob@abc.com</span>   <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450305346000  
2</span> <span style="font-weight: 400;">bob</span>   <span style="font-weight: 400;">bob@ghi.com</span>   <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450306397000</span></span></pre>

<span style="font-weight: 400;">Note that there are two more records for the Hive external table</span> <span style="font-weight: 400;">`test_jdbc_users`.</span> <span style="font-weight: 400;">The two new records matches the new content of the</span> `<span style="font-weight: 400;">users</span>` <span style="font-weight: 400;">table in the mysql database.</span>

<span style="font-weight: 400;">Here we simulate a simple ETL data pipeline from database to data warehouse, in this case, Hive. The data in Hive will be the full history of user profile updates and is available for future analysis with Hive and Spark. </span>

### Schema Migration

<span style="font-weight: 400;">Finally, we’ll demonstrate how the HDFS connector can handle schema migration. The connector supports schema evolution and reacts to schema changes of data according to the</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span>`</span> <span style="font-weight: 400;">configuration. The</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span> `</span><span style="font-weight: 400;">can be set to NONE, BACKWARD, FORWARD and FULL. We’ll only cover the most common mode, BACKWARD compatibility, but you can read more about schema evolution at</span> [<span style="font-weight: 400;">http://docs.confluent.io/2.0.0/avro.html</span>](http://docs.confluent.io/2.0.0/avro.html)<span style="font-weight: 400;">.</span>

<span style="font-weight: 400;">If a schema is evolved in a backward compatible way, we can always use the latest schema to query all the data uniformly. For example, removing fields is backward compatible change to a schema because when we encounter records written with the old schema that contain these fields we can just ignore them. Adding a field with a default value is another very common backward compatible schema change.</span>

<span style="font-weight: 400;">If BACKWARD is specified in the</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span>`</span> <span style="font-weight: 400;">setting, the connector keeps track of the latest schema used in writing data to HDFS, and if a data record with a schema version larger than current latest schema arrives the connector commits the current set of files and writes the data record with new schema to new files. For data records arriving at a later time with schema of an earlier version, the connector projects the data record to the latest schema before writing to the same set of files in HDFS.</span>

<span style="font-weight: 400;">If Hive integration is enabled, we need to specify the</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span>`</span> <span style="font-weight: 400;">to be BACKWARD, FORWARD or FULL. This ensures that the Hive table schema is able to query all the data under a topic written with different schemas. If the</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span>`</span> <span style="font-weight: 400;">is set to BACKWARD, the Hive table schema for a topic will be equivalent to the latest schema in the HDFS files under that topic that can query the whole data of that topic.</span>

<span style="font-weight: 400;">To make a backward compatible change in our source JDBC system, we drop a column in the</span> `<span style="font-weight: 400;">users</span> `<span style="font-weight: 400;">table in the database, effectively removing a field from the data.</span>

<pre><span style="font-weight: 400; font-size: 12px;">mysql> ALTER TABLE users DROP COLUMN name;  
mysql> INSERT INTO users (email, department) VALUES ('charlie@abc.com', 'sales');  
mysql> INSERT INTO users (email, department) VALUES ('daniel@abc.com', 'engineering');</span></pre>

<span style="font-weight: 400;">The Avro converter used by Kafka Connect will register a new schema with a higher version in Schema Registry. The HDFS connector detects the schema change and will react according to the</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">schema.compatibility</span>`</span> <span style="font-weight: 400;">configuration. In the demo, we set</span> `<span style="font-weight: 400;">s<span style="font-size: 12px;">chema.compatibility</span> </span>`<span style="font-weight: 400;">to be BACKWARD, which means that the table schema for</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">test_jdbc_users</span> `</span><span style="font-weight: 400;">will be equivalent to the latest Avro schema in the HDFS files under</span> <span style="font-size: 12px;">`<span style="font-weight: 400;">/topics/test_jdbc_users</span>`</span><span style="font-weight: 400;">.  As the data in HDFS are written with backward compatible schemas, the Hive table schema can be used to query whole data under</span> `<span style="font-weight: 400;">/topics/test_jdbc_users</span>`<span style="font-weight: 400;">, To verify:</span>

<pre><span style="font-size: 12px;"><span style="font-weight: 400;">hive> SELECT * FROM test_jdbc_users;  
OK  
1</span> <span style="font-weight: 400;">alice@abc.com</span>   <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450305345000  
1</span> <span style="font-weight: 400;">alice@def.com</span>   <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450306396000  
4</span> <span style="font-weight: 400;">daniel@abc.com</span>  <span style="font-weight: 400;">engineering</span> <span style="font-weight: 400;">1450306767000  
2</span> <span style="font-weight: 400;">bob@abc.com</span>     <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450305346000  
2</span> <span style="font-weight: 400;">bob@ghi.com</span>     <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450306397000  
3</span> <span style="font-weight: 400;">charlie@abc.com</span> <span style="font-weight: 400;">sales</span>       <span style="font-weight: 400;">1450306766000</span></span></pre>

<span style="font-weight: 400;">We see that all the six records are in</span> `<span style="font-weight: 400;">test_jdbc_users</span>` <span style="font-weight: 400;">and the</span> `<span style="font-weight: 400;">name</span>` <span style="font-weight: 400;">column no longer appears. While it still exists in the old data files, it is ignored by the Hive query because the field is not included in the latest schema.</span>

## Summary

<span style="font-weight: 400;">In this blog, we built an ETL pipeline with Kafka Connect combining the JDBC and HDFS connectors. This pipeline captures changes in the database and loads the change history to a data warehouse, in this case Hive. </span>

<span style="font-weight: 400;">We have also demonstrated some useful features offered by the JDBC Kafka connector and HDFS Kafka connector such as change capture, schema migration and custom partitioning. To learn more about Kafka Connect, including the design, architecture and usage, please visit</span> [<span style="font-weight: 400;">http://docs.confluent.io/2.0.0/connect/index.html</span>](http://docs.confluent.io/2.0.0/connect/index.html)<span style="font-weight: 400;">.</span>

<span style="font-weight: 400;">If you want to develop new connectors, please visit the developer guide at</span> [<span style="font-weight: 400;">http://docs.confluent.io/2.0.0/connect/devguide.html</span>](http://docs.confluent.io/2.0.0/connect/devguide.html)<span style="font-weight: 400;">.</span>

Thanks to the team members who provided valuable feedback: Ewen Cheslack-Postava, Gwen Shapira, Jeff Hartley, Joe Adler, and Neha Narkhede.

</span></div>
