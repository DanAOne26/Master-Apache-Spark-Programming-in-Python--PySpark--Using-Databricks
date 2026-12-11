# Section 13 Capstone Project Notes

## Content
69. [Project Source Code and Resources](#69-project-source-code-and-resources)
70. [Project Scope and Background](#70-project-scope-and-background)
71. [Data Transformation Requirement](#71-data-transformation-requirement)
72. [Setup Your Starter Project](#72-setup-your-starter-project#)
73. [Test Your Started Project](#73-test-your-started-project)
74. [Setup Your Source Control and Process](#74-setup-your-source-control-and-process#)
75. [Create Youir Project CI  CD Pipeline](#75-create-youir-project-ci--cd-pipeline#)
76. [Develop Code](#76-develop-code)
77. [Write Test Cases](#77-write-test-cases)
78. [Working with Kafka integration](#78-working-with-kafka-integration)
79. [Estimating Resources for Your Application](#79-estimating-resources-for-your-application#)



<img src="pics/name.png" width="800" />
<br>
<br>



## 69. Project Source Code and Resources

[⬆ Back to content](#content)

### Project Source Code and Resources       
**Project Source Code**

All the project source code, data, and other resources are available in the resources of this lecture.

You can download the zip file for the following

1. SBDL - Starter       
2. SBDL     

Keep Learning and Keep Growing.


[⬆ Back to content](#content)


## 70. Project Scope and Background

[⬆ Back to content](#content)

Let's start with some project background. You are working for a large multinational bank. Your bank has a master data management platform. Let's call it an MDM platform. But what is an MDM platform? An MDM platform is basically a central data management platform.


<img src="pics/MDM_Platform.png" width="300" />
<br>
<br>


The MDM platform is designed to synchronize master data within applications across the enterprise. It is critical to manage data that accurately represents business entities such as clients, employees, products, and facilities. An MDM platform does not record transactions. But they maintain an accurate gold copy of all the entities and facilities within the organization. The point is straight.

MDM provides a reliable repository for managing and sharing accurate entity data for all lines of business and different systems. 

<img src="pics/MDM_Platform_1.png" width="800" />
<br>
<br>

The MDM system works in both ways. It collects data from different systems to keep itself up to date with all entity changes. It also shares data with other systems, so they use the true golden copy of the entities.


So we already have an MDM system in place. One side of the system collects data from almost every other system in the bank. You already have a data collection and management system in place. We are not going into the details of how that part of the MDM works. So here is the system in scope.

But how do these systems collect data from the MDM? Let's try to understand it.

The MDM system exposes some APIs for reading the most updated copy of the desired entity. 

<img src="pics/MDM_Platform_API.png" width="800" />
<br>
<br>

So other systems in the bank will call the MDM API to query about an entity. For example, if you want to know the most up-to-date address of a customer, you can call an MDM API asking for the customer's address. And the MDM API will return the correct address entity for the given customer. All this works perfectly fine, and we are not going into the details of this portion of the system. However, many MDM consumer applications also maintain a copy of the entities. For example, let's assume a customer churn prediction system keeps a copy of the customer details, addresses, etc. 

Why do they keep a copy? Because they need to have a local copy of the data for creating BI reports and dashboards and generating predictions. These reports do not work reading data from the remote MDM system. The API interface is not a good solution for such requirements. The API system is in place, but it is not an excellent solution to fulfill our requirements. So let me remove the API also from the scope.

<img src="pics/MDM_Platform_no_API.png" width="800" />
<br>
<br>

We have many downstream systems needing a copy of the MDM entities. So we have a new problem. How do we send the MDM entity data to these downstream systems? That's the problem we need to solve. We have an option to connect to the MDM system and ingest data downstream. But we have many such downstream systems. And we do not want all those systems to connect to the MDM and start copying data. That will be too much for the MDM system. I mean, so many systems connecting to the MDM platform and copying data from MDM will put a lot of workload on the MDM. This approach is not scalable. So how do we design it?

You decided to put a Kafka system in between these two ends. Once you have Kafka, we will bring entity data from MDM to Kafka. Then let these systems read from Kafka. This arrangement will make our system scalable without too much load on the MDM platform. We will bring data from MDM to Kafka once every day.

<img src="pics/MDM_Platform_Kafka.png" width="800" />
<br>
<br>

These systems can read the latest copy of the data from Kafka. Some might want to read it every day and synchronize their copies. Other systems might want to read from Kafka weekly and synchronize weekly. It depends on their requirement. In the worst case, the entity data will be outdated by a day. And that's your end-to-end data processing pipeline. If this pipeline works fine, you can increase the frequency to hourly. I mean, we are not creating a real-time data pipeline. It is a batch data flow pipeline that could be running weekly, daily, or even hourly depending upon the business requirements. 

You are assigned to the project to create the data pipeline between MDM and Kafka. I mean this project will bring data from the MDM platform, process and prepare it according to the given requirement and send it to the Kafka cluster. That is all for this capstone project. Consuming data from the Kafka topic and taking it to the downstream system is designed and developed by the downstream system team.

<img src="pics/MDM_Platform_Kafka_1.png" width="800" />
<br>
<br>

Now let's focus on this part and elaborate on the design details. We also have a Big data Hadoop cluster in the banking system. It is a dedicated Hadoop cluster, and you have some big data tools such as Hive and Spark already installed and configured in this platform. You are looking for opportunities to use the big data Hadoop cluster and PySpark to develop the MDM to Kafka pipeline. 

<img src="pics/MDM_Platform_Kafka_2.png" width="800" />
<br>
<br>

You started talking to the MDM team to understand how you can read data from the MDM platform using PySpark. MDM platform team gave you the following information. 

1. We have 500+ entities
2. MDM platform is already exporting all the entities to the Hadoop platform daily
3. It is a full data load every day
4. We export complete entity data daily and maintain 7 days of exports
5. The data export is available in Hive tables and is partitioned by the load_date
6. You can take the data for any load_date from the Hive tables and build your pipeline to Kafka

So here is the final situation. You already have a data ingestion pipeline in place. Data from MDM is being ingested into Hive tables. So your data ingestion problem is solved. All you need is to read data from Hive tables, process and prepare it according to your requirement and push it to Kafka. Looks like a small project. But it is a fairly complex project, and you will realize the complexities as we start detailing the requirements. But for now, let's define the high-level scope of the work. 


We have entity data available in the Hive tables. The data ingestion pipeline is already in place. We are supposed to develop a Spark application that does the following. Takes load_date as an input argument. Reads entity data from the hive tables for the given load date. Process and prepare data according to the requirements Sends prepared entity to Kafka topic. You must also follow all the standard best practices, such as modular design, code reuse, unit testing, etc. You are also given a task to estimate the computation requirement, such as the number of executors, CPU cores, memory, etc., and recommend the job configuration for smooth running. You also need to work with the DevOps team and help them define a CI/CD pipeline for this project.

<img src="pics/MDM_Platform_Kafka_scope.png" width="1000" />
<br>
<br>

That's all for the project scope and background. In the following lecture, we will discuss input data and transformation requirements.

[⬆ Back to content](#content)



## 71. Data Transformation Requirement

[⬆ Back to content](#content)

We talked about the high-level project requirement and scope in the earlier lecture. Here is the diagram:

<img src="pics/MDM_Platform_Kafka_scope.png" width="1000" />
<br>
<br>

Now let's talk about the data and the transformation requirements. You are asked to read the raw data about the entities and prepare it for sending to Kafka.

Let me explain the requirement for one entity. We have an account entity. The raw data for the account entity is exported into three hive tables. Here is the list of tables.

**Account Entity tables**       
- Account
- Parties
- Party Address

So, the account entity is made up of combining data from all three tables. Let me show you some sample records from all three tables. So we have some records in the account table, as shown here.

<img src="pics/71-tables.png" width="1000" />
<br>
<br>

**Accounts table**
You have an active indicator, account id, account start date, legal title one and legal title two, etc. 

**Parties Table**
Each account is linked with one or more parties. You can see the account id and party id in the parties table. The party id is the primary key of the parties table, and the account id is a foreign key from the account table. One account may have one or more parties associated with it. 

**Party Address Table**
Similarly, each party may have an address. Simple.

These three tables are for one entity. We have a few hundred entities, so the complete project for moving all entities is an enormous requirement. But for our purpose, we will work for one entity, and the same approach is applied to other entities in the bank.

We have three tables, and we need to read all three tables, combine data for each account and create one entity record. In this example, we have ten unique account ids. So the end result should send ten account entity records to the Kafka topic. Each entity record combines account information, associated parties, and addresses. 

Now let me show you one final record. Here it is. 

```json
{
    "eventHeader": {
        "eventIdentifier": "38d57237-a566-4ec4-a471-f659e9ce8437",
        "eventType": "SBDL-Contract",
        "majorSchemaVersion": 1,
        "minorSchemaVersion": 0,
        "eventDateTime": "2022-09-06T20:49:03+0530"
    },
    "keys": [
        {
            "keyField": "contractIdentifier",
            "keyValue": "6982391067"
        }
    ],
    "payload": {
        "contractIdentifier": {
            "operation": "INSERT",
            "newValue": "6982391067"
        },
        "sourceSystemIdentifier": {
            "operation": "INSERT",
            "newValue": "BDL"
        },
        "contactStartDateTime": {
            "operation": "INSERT",
            "newValue": "2018-08-29T17:18:59.000+05:30"
        },
        "contractTitle": {
            "operation": "INSERT",
            "newValue": [
                {
                    "contractTitleLineType": "lgl_ttl_ln_1",
                    "contractTitleLine": "Acosta Inc"
                },
                {
                    "contractTitleLineType": "lgl_ttl_ln_2",
                    "contractTitleLine": "David Walker"
                }
            ]
        },
        "taxIdentifier": {
            "operation": "INSERT",
            "newValue": {
                "taxIdType": "SSP",
                "taxId": "UJLN20870916345792"
            }
        },
        "contractBranchCode": {
            "operation": "INSERT",
            "newValue": "WZTEGBTG"
        },
        "contractCountry": {
            "operation": "INSERT",
            "newValue": "Canada"
        },
        "partyRelations": [
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462817"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-N"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2018-05-16T09:53:04.000+05:30"
                },
                "partyAddress": {
                    "operation": "INSERT",
                    "newValue": {
                        "addressLine1": "251 Lee Tunnel",
                        "addressLine2": "09795 Tara Station Suite 264",
                        "addressCity": "New Michelleborough",
                        "addressPostalCode": "05505",
                        "addressCountry": "United States",
                        "addressStartDate": "2019-04-20"
                    }
                }
            },
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462820"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-S"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2017-11-20T14:18:05.000+05:30"
                }
            },
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462821"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-S"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2018-07-19T18:56:57.000+05:30"
                }
            }
        ]
    }
}
```

I opened one sample output record in the Visual Studio Code. The final output to Kafka must be a JSON record. Everything is collapsed, so you can see the top-level structure of the JSON message. We have three top-level fields in the JSON message. Event Header, Keys and Payload. The JSON message is a generic structure that is being followed for all the entities. We are working on the account entity. So let's see how account entity data fits into this JSON message structure. Let me explain the event header.

```json
    "eventHeader": {
        "eventIdentifier": "38d57237-a566-4ec4-a471-f659e9ce8437",
        "eventType": "SBDL-Contract",
        "majorSchemaVersion": 1,
        "minorSchemaVersion": 0,
        "eventDateTime": "2022-09-06T20:49:03+0530"
    },
```

So the event header has got five items:     
- eventIdentifier is a UUID for each record. You are asked to dynamically generate it for each entity.
- eventType is a fixed string. For the account entity, it will be SBDL-Contrat, as shown here.
- majorSchemaVersion and minorSchemaVersion, which are also fixed numbers.
- eventDateTime is the timestamp. This was when the event was generated for sending it to Kafka. So basically, it is a current system timestamp. 

The key is a JSON Array. You can see the entity symbol here.

```json
    "keys": [
        {
            "keyField": "contractIdentifier",
            "keyValue": "6982391067"
        }
    ],
```

Each element of the key is a struct of two fields.

- key field name
- keyValue

We have a single key field for the account entity. The value shown here is the account id. The key field name is contractIdentifier. But that's nothing but account_id. In the banking system, you are told to represent an account as a contract. So the account_id is sent as contractIdentifier. The key is an array. In our case, we have only one primary key field, so you will see only one element in the array. But some other entities may have composite keys. And they will be sending all the composite key fields in this array. But for the account entity, it is as simple as a single key field. That's all about the keys. 

The last one is the payload. And that's the actual data. So we have eight fields in the payload.      


- contractIdentifier is the account_id. So, each field goes as a set of three values.       
  - operation       
  - oldValue        
  - newValue        

In the case of the 'INSERT' operation, the old value is null, and hence it is not shown here. For our requirement, everything is an INSERT operation. We are not implementing the UPDATE operation in this phase. But in future phases, we will implement the UPDATE operation, so the JSON message is designed like this. The point is straight.

Each field goes as a set of three values.

```json
    "payload": {
        "contractIdentifier": {
            "operation": "INSERT",
            "newValue": "6982391067"
        },
    ...
    }
```

- operation
- oldValue
- newValue

For the current project, the operation type is always INSERT. The oldValue is always null and should not appear in the JSON message. The newValue is the field value from the table. 

Let's look at the next one. The contactStartDateTime is the account_start_date field from the accounts table. And you can see the values here. I hope it makes sense now. Most fields will be sent as a triplet of three values: operation, oldValue and newValue. 

```json
        "contactStartDateTime": {
            "operation": "INSERT",
            "newValue": "2018-08-29T17:18:59.000+05:30"
        },
```

In our case, the operation is always INSERT, and the oldValue is NULL. 


But some fields are combined and have different rules. Let's look at the contractTitle:

```json
        "contractTitle": {
            "operation": "INSERT",
            "newValue": [
                {
                    "contractTitleLineType": "lgl_ttl_ln_1",
                    "contractTitleLine": "Acosta Inc"
                },
                {
                    "contractTitleLineType": "lgl_ttl_ln_2",
                    "contractTitleLine": "David Walker"
                }
            ]
        },
```

So the contract title is an array of all the legal titles from the account table. Let's see the sample data. 

<img src="pics/71-tables-contractTitle.png" width="1000" />
<br>
<br>

Look at the third record. Acosta Inc is the legal title one, and David walker is the legal title two. Now come back to the JSON message. Both legal titles are combined and sent into an array of legal titles. So this is another complexity. 

The rest of the fields are simple, and you can easily understand the mapping from the account table to the JSON message.


Now let's come to the partyRelations. The partyRelations is an array of all the parties and their address. This account has got three associated parties. So you will see three parties in the partyRelations array. The address is also embedded inside the party record. Let me show you the first party. Here it is.


```json
"partyRelations": [
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462817"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-N"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2018-05-16T09:53:04.000+05:30"
                },
                "partyAddress": {
                    "operation": "INSERT",
                    "newValue": {
                        "addressLine1": "251 Lee Tunnel",
                        "addressLine2": "09795 Tara Station Suite 264",
                        "addressCity": "New Michelleborough",
                        "addressPostalCode": "05505",
                        "addressCountry": "United States",
                        "addressStartDate": "2019-04-20"
                    }
                }
            },
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462820"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-S"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2017-11-20T14:18:05.000+05:30"
                }
            },
            {
                "partyIdentifier": {
                    "operation": "INSERT",
                    "newValue": "9823462821"
                },
                "partyRelationshipType": {
                    "operation": "INSERT",
                    "newValue": "F-S"
                },
                "partyRelationStartDateTime": {
                    "operation": "INSERT",
                    "newValue": "2018-07-19T18:56:57.000+05:30"
                }
            }
        ]
```


So we have partyIdentifier, partyRelationshipType, partyRelationStartDateTime and the partyAddress. And that's all about the data and the transformation. 

We have three input tables. You can download the sample data files for those three input tables. I also showed you one output JSON sample. You can download the sample JSON output. I recommend you download all these data files and look at the input and output samples to understand the mapping and transformation requirements. In the actual project also, you will be given requirements in the same way. You will get the input and the desired output. Then you are supposed to work out the transformation logic to achieve it.



[⬆ Back to content](#content)



## 72. Setup Your Starter Project

[⬆ Back to content](#content)

Our target platform is a dedicated Hadoop cluster.


<img src="pics/72-platform-setup.png" width="800" />
<br>
<br>

So we need to develop the application on our local machine, commit it to the source control, and get it packaged and deployed using the CI/CD pipeline on the Hadoop cluster. 

We cannot use Databricks or notebook environment.

So let me put up a project directory structure.
Let's assume I have a project folder. I call it SBDL - Spark Bulk Data Load application.

We know we want to implement CI/CD pipeline for this project. So tracking dependencies in this project and automating dependency installation is critical. If we do not track dependencies and have the ability to automate them, we will not be able to build a CI/CD pipeline.

So, how do we track the dependencies? So, the first thing you need in your project is a Pipfile.

```pipfile
[[source]]
url = "https://pypi.org/simple"
verify_ssl = true
name = "pypi"

[packages]
pyspark = "*"
pytest = "*"

[dev-packages]

[requires]
python_version = "3.11.9"
```
We have only pyspark, and pytest dependencies added to the Pipfile. We will keep adding the other dependencies we need during the project development.

What else do you need? We need a .gitignore file to define a few things we do not want to push to the git repository.

```gitignore
# Default ignored files
/workspace.xml
.idea/*
lib/__pycache__/*
```

We need two things for testing. Test data and Test code. We are adding three directories and three test data files.


<img src="pics/72-project-structure.png" width="600" />
<br>
<br>

These are the same sample data files that I showed you to explain the requirement.

account_samples.csv

```csv
# accounts.csv
load_date,active_ind,account_id,source_sys,account_start_date,legal_title_1,legal_title_2,tax_id_type,tax_id,branch_code,country
2022-08-02,1,6982391060,COH,2018-03-24T13:56:45.000+05:30,Tiffany Riley,Matthew Davies,EIN,ZLCK91795330413525,ACXMGBA5,Mexico
2022-08-02,1,6982391061,ADS,2018-07-19T11:24:49.000+05:30,Garcia and Sons,Taylor Guzman,SSP,CADU39916151090321,SHJFGBML,United States
2022-08-02,1,6982391067,BDL,2018-08-29T17:18:59.000+05:30,Acosta Inc,David Walker,SSP,UJLN20870916345792,WZTEGBTG,Canada
2022-08-02,0,6982391063,ADS,2019-02-15T09:46:10.000+05:30,Christopher Moreno,,CPR,APVN98456428071508,KRGZGB9S,Canada
2022-08-02,1,6982391064,ADS,2018-03-28T15:47:43.000+05:30,Allen Group,,CPR,WJMX61093523376960,OCCKGB65,Canada
2022-08-02,1,6982391065,COR,2018-06-30T22:33:19.000+05:30,Austin Miles,,EIN,TYAB75470638120665,XCVKGB49,Canada
2022-08-02,1,6982391066,BDL,2017-08-25T03:00:00.000+05:30,Miss Lisa Lee,,SSP,WFDP61047142851240,CVYEGBJC,United States
2022-08-02,1,6982391062,CML,2017-09-24T08:14:17.000+05:30,Theresa Mays,,CPR,WTUP76582369402245,XCVKGB49,Canada
2022-08-02,1,6982391068,BDL,2018-05-11T15:24:57.000+05:30,Amanda Martin,,EIN,JDPX30428146546118,ACXMGBA5,Mexico
```

party_samples.csv

```csv
load_date,account_id,party_id,relation_type,relation_start_date
2022-08-02,6982391060,9823462810,F-N,2019-07-29T06:21:32.000+05:30
2022-08-02,6982391061,9823462811,F-N,2018-08-31T05:27:22.000+05:30
2022-08-02,6982391062,9823462812,F-N,2018-08-25T15:50:29.000+05:30
2022-08-02,6982391063,9823462813,F-N,2018-05-11T07:23:28.000+05:30
2022-08-02,6982391064,9823462814,F-N,2019-06-06T14:18:12.000+05:30
2022-08-02,6982391065,9823462815,F-N,2019-05-04T05:12:37.000+05:30
2022-08-02,6982391066,9823462816,F-N,2019-05-15T10:39:29.000+05:30
2022-08-02,6982391067,9823462817,F-N,2018-05-16T09:53:04.000+05:30
2022-08-02,6982391068,9823462818,F-N,2017-11-27T01:20:12.000+05:30
2022-08-02,6982391067,9823462820,F-S,2017-11-20T14:18:05.000+05:30
2022-08-02,6982391067,9823462821,F-S,2018-07-19T18:56:57.000+05:30
```


address_samples.csv

```csv
load_date,party_id,address_line_1,address_line_2,city,postal_code,country_of_address,address_start_date
2022-08-02,9823462810,45229 Drake Route,13306 Corey Point,Shanefort,77163,Canada,2019-02-26
2022-08-02,9823462811,361 Robinson Green,3511 Rebecca Mission,North Tyler,34118,Canada,2018-01-28
2022-08-02,9823462812,039 Daniel Mount,8219 Hernandez Lodge Suite 875,Boltonborough,71648,Mexico,2018-12-07
2022-08-02,9823462813,05550 Nancy Rapids,9471 Zachary Canyon,East Davidport,02504,United States,2019-04-02
2022-08-02,9823462814,5227 Wagner Pines,189 Julie Throughway,West Amanda,78962,Canada,2018-07-11
2022-08-02,9823462815,6993 Diane Alley,8945 Trevor Greens,Kendrafurt,50790,United States,2017-10-08
2022-08-02,9823462816,23450 Timothy Divide,125 Johnson Mountain Suite 701,Osbornetown,04756,Canada,2018-11-28
2022-08-02,9823462817,251 Lee Tunnel,09795 Tara Station Suite 264,New Michelleborough,05505,United States,2019-04-20
2022-08-02,9823462818,7537 Clarke Club,74089 Jerry Trail,Hunterville,19596,United States,2018-07-17
```

Those are our input data files for unit testing. And this approach is a standard approach for setting up your initial project.

We prepare some test data for unit testing and use it to define our test cases. But these are only input data. The application's end result is sending the output to the Kafka topic.

I also prepared those eight records and kept them in a file. So I added a results directory and a final_df.json file.

When we process the test data, it should generate eight JSON records for the Kafka topic.

final_df.json

```json
{"eventHeader":{"eventIdentifier":"c361a145-d2fc-434e-a608-9688caa6d22e","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391060"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391060"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"COH"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-03-24T13:56:45.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Tiffany Riley"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"Matthew Davies"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"ZLCK91795330413525"}},"contractBranchCode":{"operation":"INSERT","newValue":"ACXMGBA5"},"contractCountry":{"operation":"INSERT","newValue":"Mexico"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462810"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2019-07-29T06:21:32.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"45229 Drake Route","addressLine2":"13306 Corey Point","addressCity":"Shanefort","addressPostalCode":"77163","addressCountry":"Canada","addressStartDate":"2019-02-26"}}}]}}
{"eventHeader":{"eventIdentifier":"1c1f4df6-8d4f-4c52-9ba6-165babe48f67","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391061"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391061"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"ADS"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-07-19T11:24:49.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Garcia and Sons"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"Taylor Guzman"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"CADU39916151090321"}},"contractBranchCode":{"operation":"INSERT","newValue":"SHJFGBML"},"contractCountry":{"operation":"INSERT","newValue":"United States"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462811"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2018-08-31T05:27:22.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"361 Robinson Green","addressLine2":"3511 Rebecca Mission","addressCity":"North Tyler","addressPostalCode":"34118","addressCountry":"Canada","addressStartDate":"2018-01-28"}}}]}}
{"eventHeader":{"eventIdentifier":"38d57237-a566-4ec4-a471-f659e9ce8437","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391067"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391067"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-08-29T17:18:59.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Acosta Inc"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"David Walker"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"UJLN20870916345792"}},"contractBranchCode":{"operation":"INSERT","newValue":"WZTEGBTG"},"contractCountry":{"operation":"INSERT","newValue":"Canada"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462817"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2018-05-16T09:53:04.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"251 Lee Tunnel","addressLine2":"09795 Tara Station Suite 264","addressCity":"New Michelleborough","addressPostalCode":"05505","addressCountry":"United States","addressStartDate":"2019-04-20"}}},{"partyIdentifier":{"operation":"INSERT","newValue":"9823462820"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-S"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2017-11-20T14:18:05.000+05:30"}},{"partyIdentifier":{"operation":"INSERT","newValue":"9823462821"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-S"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2018-07-19T18:56:57.000+05:30"}}]}}
{"eventHeader":{"eventIdentifier":"38b24610-3bb9-4adc-8f8c-cfc3c24877f2","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391064"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391064"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"ADS"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-03-28T15:47:43.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Allen Group"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"CPR","taxId":"WJMX61093523376960"}},"contractBranchCode":{"operation":"INSERT","newValue":"OCCKGB65"},"contractCountry":{"operation":"INSERT","newValue":"Canada"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462814"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2019-06-06T14:18:12.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"5227 Wagner Pines","addressLine2":"189 Julie Throughway","addressCity":"West Amanda","addressPostalCode":"78962","addressCountry":"Canada","addressStartDate":"2018-07-11"}}}]}}
{"eventHeader":{"eventIdentifier":"40a7cb7f-3996-47db-85ae-13d08d5998ea","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391065"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391065"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"COR"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-06-30T22:33:19.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Austin Miles"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"TYAB75470638120665"}},"contractBranchCode":{"operation":"INSERT","newValue":"XCVKGB49"},"contractCountry":{"operation":"INSERT","newValue":"Canada"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462815"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2019-05-04T05:12:37.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"6993 Diane Alley","addressLine2":"8945 Trevor Greens","addressCity":"Kendrafurt","addressPostalCode":"50790","addressCountry":"United States","addressStartDate":"2017-10-08"}}}]}}
{"eventHeader":{"eventIdentifier":"b96bc28e-e949-4f08-ae7d-e0787d2b02fc","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391066"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391066"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2017-08-25T03:00:00.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Miss Lisa Lee"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"WFDP61047142851240"}},"contractBranchCode":{"operation":"INSERT","newValue":"CVYEGBJC"},"contractCountry":{"operation":"INSERT","newValue":"United States"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462816"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2019-05-15T10:39:29.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"23450 Timothy Divide","addressLine2":"125 Johnson Mountain Suite 701","addressCity":"Osbornetown","addressPostalCode":"04756","addressCountry":"Canada","addressStartDate":"2018-11-28"}}}]}}
{"eventHeader":{"eventIdentifier":"2d6234a7-959e-4b89-837e-58f45d66d734","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391062"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391062"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"CML"},"contactStartDateTime":{"operation":"INSERT","newValue":"2017-09-24T08:14:17.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Theresa Mays"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"CPR","taxId":"WTUP76582369402245"}},"contractBranchCode":{"operation":"INSERT","newValue":"XCVKGB49"},"contractCountry":{"operation":"INSERT","newValue":"Canada"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462812"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2018-08-25T15:50:29.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"039 Daniel Mount","addressLine2":"8219 Hernandez Lodge Suite 875","addressCity":"Boltonborough","addressPostalCode":"71648","addressCountry":"Mexico","addressStartDate":"2018-12-07"}}}]}}
{"eventHeader":{"eventIdentifier":"f752ac70-9992-44a5-b5af-579086578c2c","eventType":"SBDL-Contract","majorSchemaVersion":1,"minorSchemaVersion":0,"eventDateTime":"2022-09-06T20:49:03+0530"},"keys":[{"keyField":"contractIdentifier","keyValue":"6982391068"}],"payload":{"contractIdentifier":{"operation":"INSERT","newValue":"6982391068"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-05-11T15:24:57.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Amanda Martin"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"JDPX30428146546118"}},"contractBranchCode":{"operation":"INSERT","newValue":"ACXMGBA5"},"contractCountry":{"operation":"INSERT","newValue":"Mexico"},"partyRelations":[{"partyIdentifier":{"operation":"INSERT","newValue":"9823462818"},"partyRelationshipType":{"operation":"INSERT","newValue":"F-N"},"partyRelationStartDateTime":{"operation":"INSERT","newValue":"2017-11-27T01:20:12.000+05:30"},"partyAddress":{"operation":"INSERT","newValue":{"addressLine1":"7537 Clarke Club","addressLine2":"74089 Jerry Trail","addressCity":"Hunterville","addressPostalCode":"19596","addressCountry":"United States","addressStartDate":"2018-07-17"}}}]}}
```

I manually prepared those records and kept them here, ready for testing. If my application generates eight records that match these eight records, I am sure all the processing is done correctly.

We also need some test code. Right? So let me add the test_pytest_sbdl.py file. We will write my unit test code in this file and plan to use the pytest framework for unit testing.

Why pytest? Because the pytest is the most popular unit testing framework in Python. It is super simple and powerful as well.

We have only one test case here that validates the spark version.

test_pytest_sbdl.py

```python
import pytest

from lib.Utils import get_spark_session


@pytest.fixture(scope='session')
def spark():
    return get_spark_session("LOCAL")


def test_blank_test(spark):
    print(spark.version)
    assert spark.version == "3.3.0"
```


We will remove this test case later and write real test cases. However, we want to have something meaningful in my starter project, and that's why we add a simple test case. 

Software engineering practice demands you to prepare your test cases even before you code your application.

I prepared some input data and a list of expected outputs. I will write test cases to validate my application  and pass the test case if the output matches the results I already prepared.

What else do you need? I know I will need one main file. We know we will take two command line arguments for my project. Environment and Load date.

sbdl_main.py

```python
import sys

from lib import Utils
from lib.logger import Log4j

# This is our starter main method.
if __name__ == '__main__':

    if len(sys.argv) < 3:
        # Environments and load date
        # The environment tells which environment the project is running.
        # The load date is another argument and is part of the requirement.
        # We need a load date and process data only for the given load date.
        print("Usage: sbdl {local, qa, prod} {load_date} : Arguments are missing")
        sys.exit(-1)

    # Then we created a Spark Session and used a Utils package to create the Spark session.
    job_run_env = sys.argv[1].upper()
    # We are also using the Log4J package to create a logger.
    load_date = sys.argv[2]

    spark = Utils.get_spark_session(job_run_env)
    logger = Log4j(spark)

    logger.info("Finished creating Spark Session")
```

We need to follow a modular design and apply code reuse wherever possible. So instead of writing all our code in the sbdl_main.py, I will create a library and reusable functions. So let me add a lib directory to the project. Python library needs an empty __init__.py file.

For a start, I also created Utils and logger packages. I defined the get_spark_session() function in the Utils.py.

Utils.py

```python
from pyspark.sql import SparkSession

# The get_spark_session() will create a new Spark Session depending on the current environment.
# So, when I am running my project locally, it will create a Spark session configured according to the local environemnt.
# Similarly, when running it in other environments, such as QA or PROD,
def get_spark_session(env):
    # We have an if/else to configure the Spark session according to the environment.
    if env == "LOCAL":
        return SparkSession.builder \
            .config('spark.driver.extraJavaOptions',
                    '-Dlog4j.configuration=file:log4j.properties') \
            .master("local[2]") \
            .enableHiveSupport() \
            .getOrCreate()
    else:
        return SparkSession.builder \
            .enableHiveSupport() \
            .getOrCreate()
```

The next important thing is to set up your logger. We can use the print statement to send some debug messages to the console. However, using print for debugging messages is not a good practice. We cannot switch off the print messages without changing the code. So it is a good practice to set up a logger for your application. That's why I also created a logger package.

Spark uses Log4J for logging. So it is a good idea to reuse the same log4j that Spark uses. And this package does the necessary things to get the Log4J instance from Spark and set it up for our application.

logger.py

```python
class Log4j(object):
    def __init__(self, spark):
        log4j = spark._jvm.org.apache.log4j
        self.logger = log4j.LogManager.getLogger("sbdl")

    def warn(self, message):
        self.logger.warn(message)

    def info(self, message):
        self.logger.info(message)

    def error(self, message):
        self.logger.error(message)

    def debug(self, message):
        self.logger.debug(message)
```

The Log4J also requires a log4j.properties file.

log4j.properties

```properties
# Set everything to be logged to the console
log4j.rootCategory=WARN, console

# define console appender
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.out
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n

#application log
log4j.logger.sbdl=INFO, console, file
log4j.additivity.sbdl=false

#define following in Java System
# -Dlog4j.configuration=file:log4j.properties

# Recommendations from Spark template
log4j.logger.org.apache.spark.repl.Main=WARN
log4j.logger.org.spark_project.jetty=WARN
log4j.logger.org.spark_project.jetty.util.component.AbstractLifeCycle=ERROR
log4j.logger.org.apache.spark.repl.SparkIMain$exprTyper=INFO
log4j.logger.org.apache.spark.repl.SparkILoop$SparkILoopInterpreter=INFO
log4j.logger.org.apache.parquet=ERROR
log4j.logger.parquet=ERROR
log4j.logger.org.apache.hadoop.hive.metastore.RetryingHMSHandler=FATAL
log4j.logger.org.apache.hadoop.hive.ql.exec.FunctionRegistry=ERROR
```


Almost every application will also require some configuration files. So let me add a conf directory and include two configuration files. sdbl.conf and spark.conf:

<img src="pics/72-project-structure-2.png" width="600" />
<br>
<br>

We will use sbdl.conf to keep application-specific configurations. This approach gives me the flexibility to configure my application for different environments using a single config file.

sdbl.conf

```conf
# We have one section for LOCAL mode configurations.
[LOCAL]
enable.hive = false
hive.database = null
kafka.topic = sbdl_kafka_cloud
# Then we need to deploy the application in the QA cluster, so we have a section for QA.
[QA]
enable.hive = true
hive.database = sbdl_db_qa
kafka.topic = sbdl_kafka_qa
# Similarly, we have a separate section for the production environment.
[PROD]
enable.hive = true
hive.database = sbdl_db
kafka.topic = sbdl_kafka
```

And spark.conf will be dedicated to spark configurations.

spark.conf

```conf
[LOCAL]
spark.app.name = sbdl-local
spark.executor.instances = 2
spark.executor.cores = 1
spark.executor.memory = 1G
spark.sql.shuffle.partitions = 5
[QA]
spark.app.name = sbdl-qa
spark.executor.instances = 2
spark.executor.cores = 1
spark.executor.memory = 4G
spark.sql.shuffle.partitions = 1000
[PROD]
spark.app.name = sbdl
spark.executor.instances = 2
spark.executor.cores = 1
spark.executor.memory = 4G
spark.sql.shuffle.partitions = 1000
```

So a typical Spark project requires at-least two configuration files. These config files can have different sections.

Lastly, we will need one shell script to submit your spark application. We know the spark application must use the spark-submit command to start executing on the cluster. So you need a shell script containing the spark-submit command.

sbdl_submit.sh

```sh
spark-submit --master yarn --deploy-mode cluster \
--py-files sdbl_lib.zip \
--files conf/sdbl.conf,conf/spark.conf,log4j.properties \
sbdl_main.py qa 2022-08-02
```

We will add a few more things as we develop our application.

We achieved a significant milestone and created a starter project. We created a typical project structure for any Spark project that goes on Hadoop platform. Your company may already have a similar project template.

I have included the starter project with the directory structure and files in your download resources.

[⬆ Back to content](#content)



## 73. Test Your Started Project

[⬆ Back to content](#content)

We will work in 'Project\SBDL - Starter' folder.

Create a miniconda environemnt:

    tertminal --> conda create -n pyspark-local -c conda-forge python=3.10 openjdk=17 pytest pip

Activate it:

    terminal --> conda activate pyspark-local



Install pyspark:

     (pyspark-local) terminal --> python -m pip install "pyspark==3.3.0"

Add java home to user environment path

     (pyspark-local) terminal --> $env:JAVA_HOME = Join-Path $env:CONDA_PREFIX "Library"

Import packages:

    (pyspark-local) terminal --> python -c "import sys, pyspark, pytest; print(sys.version); print('PySpark:', pyspark.__version__); print('pytest:', pytest.__version__)"

Check for broken dependancies:

    terminal --> python -m pip check

Check installed python version:     
    terminal --> python --version

    result: Python 3.10.22

We also need pip and pipenv for this project.

Check for pip version           
    terminal --> pip --version

If you have Python 3.10, you will most likely have pip installed. It comes with Python.

Install pip env     
    terminal --> pip install pipenv     
    or for miniconda setup:     
    terminal --> conda install pipenv       

Now you need to add the pipenv scripts to your PATH environment variable.

But where are your pipenv scripts? Let us check that. So this command tells us the location of your site-packages.
    terminal --> py -m site --user-site

    result: C:\Users\user_name\AppData\Roaming\Python\Python314\site-packages

Copy the site package location and replace the last part from this location with the Scripts.       

Modified location: C:\Users\user_name\AppData\Roaming\Python\Python314\Scripts

Now you need to add this location to your PATH environment variable. You can use the SETX command to add this value to your PATH.

Here is an example of the SETX command.     
    terminal --> setx PATH "%PATH%;C:\Users\user_name\AppData\Roaming\Python\Python314\Scripts"

    result: SUCCESS: Specified value was saved.

But you can also go to the Windows Advanced System Settings and modify your PATH environment variable to include this directory in your PATH.

Assuming you added the location to the PATH environment variable, you can now start a new command window and test it.       
    terminal --> pipenv --version

    result: pipenv, version 2026.7.1

Set parameters in IDE:      
- PyCharm - Run/Debug Configuration/main.py     
   - Configuration tab/Parameters: local 2022-08-02     
   - click 'OK' button      
- VS Code setup
    - Open the course repository root and select the pyspark-dev interpreter using Ctrl+Shift+P → Python: Select Interpreter.

```json
{
    "version": "0.2.0",
    "configurations": [
        {
            "name": "SBDL: Starter",
            "type": "debugpy",
            "request": "launch",
            "program": "${workspaceFolder}/Section 13 Capstone Project/SBDL - Starter/sbdl_main.py",
            "cwd": "${workspaceFolder}/Section 13 Capstone Project/SBDL - Starter",
            "args": ["local", "2022-08-02"],
            "console": "integratedTerminal"
        },
        {
            "name": "SBDL: Developed",
            "type": "debugpy",
            "request": "launch",
            "program": "${workspaceFolder}/Section 13 Capstone Project/SBDL/main.py",
            "cwd": "${workspaceFolder}/Section 13 Capstone Project/SBDL",
            "args": ["local", "2022-08-02"],
            "console": "integratedTerminal"
        }
    ]
}
```

    - Ensure the configuration’s JAVA_HOME points to Java 17 in your Conda environment.
    - Open Run and Debug and press F5.

Open the project folder (Project\SBDL - Starter) in IDE (Pycharm or VSCode) and run main.py:

    terminal --> python sbdl_main.py local 2022-08-02

Run the tests

    terminal --> python -m pytest test_pytest_sbdl.py -v -s

The test should pass successful.

[⬆ Back to content](#content)



## 74. Setup Your Source Control and Process


[⬆ Back to content](#content)

Now it's time to push the starter project into source control, so your team can start working on it. We have many source control systems in the market. GitHub, GitLab and BitBucket are amongst the most popular ones. Cloud providers such as Azure also offer Git source control. However, all of these are an implementation of an open source git distributed version control system. So they work in the same way. You learn to work with one, the same applies to all the tools. 

We will be using the Free GitHub edition for our project.

We will use public repository SBDL - https://github.com/DanAOne26/SBDL

Anyone can come and look at the repository to see the code. In your company, you will only have a private repository and grant permissions to your team. It should not be open to everyone.

But we have only one master branch. We do not want all your team members to push incorrect or incomplete code in the master branch and corrupt it. We do not want all your team members to push incorrect or incomplete code in the master branch and corrupt it. So we need to create some more branches and establish a process that the team should follow.

Create a new branch named 'release'

    terminal --> git checkout -b release

Publish the branch

    terminal --> git push -u origin release

Create one more branch named 'dev' 

    terminal --> git checkout -b dev

Publish the branch

    terminal --> git push -u origin dev


Check the branches 

    terminal --> git branch


We should protect the amin branch as we set cofigurations in repo settings

- repo/settings/branches/add rule/
- Branch name pattern - main
  - Enable Require pull request before merging
  - Disable Require approvals
  - Create

We will protect this branch, so anyone willing to commit code in this branch must raise a pull request. In an ideal case, you should add at least one or two reviewers. And that's necessary, so your team cannot commit anything to the main branch without a proper review and approval process. We have many other protections but let's keep it simple for this project.

Now go to the home page and you will see three branches. That's all. We are now ready to start working on this project.

But Why I created three branches. And what is my code commit process? Let's define it. We have three branches in this project. Master, Release and Dev.

<img src="pics/72-git-branches-structure.png" width="600" />
<br>
<br>

The master branch is dedicated to production deployment. The code from the master branch will go to the production environment. So, the master branch must be highly protected. No team member should be directly working or committing anything to the master branch. The Release branch is dedicated to the QA environment. The code from the release branch will go to the QA environment. In an ideal case, your team should also not work directly in the release branch. The Dev branch is for the development team. But your team members will not work in the dev branch also. So where do they work? Let's assume I am a developer on your team. I want to work on this project and add some new features to this starter project. So I will create one new branch for myself. Then I will work in my branch and commit the code. Then I will raise a pull request to merge my changes into the Dev branch. Everyone will do the same. So all the team members will create one branch for themselves, make changes and raise a pull request for the dev branch.

End of the development cycle, everyone in the team will make sure to commit changes in the dev branch. Once all the changes are received in the dev branch, one team member will merge the dev branch into the release branch. And that's the end of the QA release.

The final code from the release branch will go to QA for testing. Once you have the testing signoff, you will merge the release branch to the master branch, so the code from the master branch will go to production. That's a typical process in most projects. 

How does it work in real life? Let's assume I am a developer in the team. I want to make some changes to the project, So I will create one feature branch. Let us do it. I will go to the repository and create a new branch for myself. The source for the feature is the dev branch. Give some name to your feature branch and create it. The source for the feature is the 'dev' branch. Give some name to your feature branch and create it.

Check if we are currently on 'dev' branch

    terminal --> git branch

Create branch named 'feature-1' 

    terminal --> git checkout -b feature-1

Publish the branch

    terminal --> git push -u origin feature-1

Come back to the home page, and you will see one more branch.

We have a copy of our project on our loccal machine

Enable virtual environemnt and test the project.

    terminal --> conda activate pyspark-local

Run the project

    terminal --> python main.py local 2022-08-02

Run the tests

    terminal --> python -m pytest test_pytest_sbdl.py -v -s

The test should pass successful.


Now let's assume I want to make some changes. So I was given a task to create a ConfigLoader package. Let me add some code. That's all. I have made and tested my changes, and I know it works perfectly fine. I mean, I just copied some code here for the demo. But in an actual project, you will develop, test, and prepare. I am assuming all that is done.


ConfigLoader.py

```python
import configparser
from pyspark import SparkConf


def get_config(env):
    config = configparser.ConfigParser()
    config.read("conf/sbdl.conf")
    conf = {}
    for (key, val) in config.items(env):
        conf[key] = val
    return conf


def get_spark_conf(env):
    spark_conf = SparkConf()
    config = configparser.ConfigParser()
    config.read("conf/spark.conf")

    for (key, val) in config.items(env):
        spark_conf.set(key, val)
    return spark_conf


def get_data_filter(env, data_filter):
    conf = get_config(env)
    return "true" if conf[data_filter] == "" else conf[data_filter]
```


Now I want to push my code to the source control.

Check that we are on feature-1 branch

    terminal --> git branch

Check changes

    terminal --> git status

Add the changes

    terminal --> git add .

Commit the changes

    terminal --> git cm 'added ConfigLoader'

Push the changes to the repo

    terminal --> git push

My code went to the repository. Let me go to my repository and see it. GitHub is smart enough to tell me about a new change waiting for the merge.

So let's assume I am done with my development. Now it's time to realize the code for the QA environment. I will raise a pull request to merge my changes to the dev branch.

Create a new Pull Request (PR) and set the 'feature-1' branch as a source and 'dev' branch as a destination. Create the Pull Request.

We raised a pull request to merge your changes to the dev branch. We will leave it here and inform my team lead or someone else in the team to review it once and approve it.

I will go to the pull request, hit the merge button, and confirm it.

And that's what we wanted. The dev branch is to collect changes from all the developers in the team. Once everything has arrived in the dev branch, we will do one round of testing in the dev branch. If everything is fine, we will merge the dev branch change to the release branch and deploy it in the QA environment.

Let's assume dev branch testing is done. Everything is perfectly fine. We are ready to merge all the changes from the dev branch to the release branch. How to do it? Raise a new pull request. 

Create a new Pull Request (PR) and set the 'dev' branch as a source and 'release' branch as a destination. Create the Pull Request, approve it also and merge the changes. It should be done by a reviewer, for that's fine for the demo. We are the only one here, so we will approve it.

Now we will deploy the release branch to the QA environment, and the testing team will perform the testing activity. If there are bugs, we will fix them and merge bug fixes in the release branch once again. Deploy the changes, and the testing team will retest them. Development and bug fix works in the same way. I will create a new bug fix branch from the release branch, fix the issues and merge it back to the release branch. Now let's assume everything is done. My release branch is final. We know the code in this branch is fully functional, and there are no open issues. My testing team has given a signoff on this branch. So, you are now ready to go live. So, I will again raise one pull request to merge the release branch to the main branch.

Create a new Pull Request (PR) and set the 'release' branch as a source and 'main' branch as a destination. Create the Pull Request. The reviewer will review it and approve it.

That is all. Go back to home page. Let's check if my code changes have arrived in the main branch.

So we are now ready to deploy the master branch to the production environment and go live.

In a typical project, we will set up a code repository and create multiple branches. I showed you three branches to start with - master, release, dev and more. However, different projects might create a different branching structure. But these three are at the minimum. Other than these three, we may have multiple feature branches that team members will create themselves. We keep on deleting those feature branches every 2 - 3 months. But these main branches are there forever.

<img src="pics/72-git-branches-structure.png" width="600" />
<br>
<br>

The code in these branches will flow controlled following a well-defined process. I gave you an overview of a typical process. So the developers will create feature branches and work in their own branches. At the end of the development cycle, all changes are collected in the dev branch. The team will perform some testing to ensure everything is working fine. Then someone from the team will merge the dev branch with the release branch and deploy it to the QA environment. Once we finish QA testing and freeze the release branch, you will merge it to the master branch and deploy changes to the production environment. 

That's how it works. And I showed you all the manual work. However, unit testing, regression testing, code quality check, and deployment to the QA or the PROD are often automated using the CI/CD pipeline. And that's what we will cover in the following lecture.


[⬆ Back to content](#content)



## 75. Create Youir Project CI  CD Pipeline

[⬆ Back to content](#content)

### Subheader



[⬆ Back to content](#content)



## 76. Develop Code

[⬆ Back to content](#content)

### Subheader



[⬆ Back to content](#content)



## 77. Write Test Cases

[⬆ Back to content](#content)

### Subheader



[⬆ Back to content](#content)



## 78. Working with Kafka integration

[⬆ Back to content](#content)

### Subheader



[⬆ Back to content](#content)



## 79. Estimating Resources for Your Application

[⬆ Back to content](#content)

### Subheader



[⬆ Back to content](#content)




