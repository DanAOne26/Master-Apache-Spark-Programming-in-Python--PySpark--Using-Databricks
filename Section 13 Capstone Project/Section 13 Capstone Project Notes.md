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


<img src="pics/75-CI-CD-flow.png" width="600" />
<br>
<br>


<img src="pics/75-CI-CD-flow-by-branch.png" width="800" />
<br>
<br>

We want automatic detection of creation or deletion of branches.

We will use Jenkins for this demo CI/CD pipeline.

Install GitHub plugin and configure GitHub connection. Set credentials with GitHub access token as a secret. 
    - Craete GitHub access token (personal access token), give it repo permissions and admin:repo hook permissions.
    - Set the token as Jenkins secret.

Select the token as a cerdential in the Jenkins connection configuration with GitHub.

This configuration should do 2 thinks
1. Auto-create a Webhook in your GitHub account
2. Send the build status back to the GitHub commit status

In the GitHub Porject repository configure webhook in Settings/Webhooks
    - Add webhook       
      - Payload URL - the url our Jenkins server is running - example: http://xx.xxx.xxx.xx:xxxx/github-webhook/        
      - Content type: application/json      
      - Which events would you like to trigger this webhook: Let me select individual events        
        - Branch or tag creation        
        - Branch or tag deletion        
        - Pull requests     
        - Pushes        
        - Active        
      - Add webhook     

This way we configure our GitHub to communicate with our Jenkins server

The Jenkis pipeline is a script as follows:

Section 13 Capstone Project\SBDL\Jenkinsfile

```groovy
pipeline {
    agent any

    stages {
        stage('Build') {
            steps {
               sh 'pipenv --python python3 sync'
            }
        }
        stage('Test') {
            steps {
               sh 'pipenv run pytest'
            }
        }
        stage('Package') {
	    when{
		    anyOf{ branch "master" ; branch 'release' }
	    }
            steps {
               sh 'zip -r sbdl.zip lib'
            }
        }
	stage('Release') {
	   when{
	      branch 'release'
	   }
           steps {
              sh "scp -i /home/prashant/cred/edge-node_key.pem -o 'StrictHostKeyChecking no' -r sbdl.zip log4j.properties sbdl_main.py sbdl_submit.sh conf prashant@40.117.123.105:/home/prashant/sbdl-qa"
           }
        }
	stage('Deploy') {
	   when{
	      branch 'master'
	   }
           steps {
               sh "scp -i /home/prashant/cred/edge-node_key.pem -o 'StrictHostKeyChecking no' -r sbdl.zip log4j.properties sbdl_main.py sbdl_submit.sh conf prashant@40.117.123.105:/home/prashant/sbdl-prod"
           }
        }
    }
}
```

Stage 'Build' - create a virtual environment and install all dependancies       
Stage 'Test' - run tests        
Stage 'Package', 'Release' or 'Deploy' - deploy the project     


Create the pipline in Jenkins:      
- New Item      
- Pipeline name: SBDL-pipeline      
- Multibranch pipeline      
- OK        

Configuration:              
- Branch Sources        
  - Add Source/GiHub        
    - Set GitHub credentials        
    - Set GitHub repository URL     
    - Validate the connection       
- Behaviors       
  - Discover branches     
    - Strategy: All branches      
  - Add 'Checkout to the matching local branch'       
  - Add 'Clean before checkout'       
  - Add 'Clean after checkout'        
  - Delete any other behavior     
- Build Configuration     
  - Mode: Jenkisfile
  - Script path: jenkisfile
- Save

We can see our pipeline on Dashboard. When we click on the pipeline we can see all branches in our repository. All pipelines should run and build successfully.

Now we open the repository and create new branch called feature-123. Modify some code and push the changes. This will trigger the pipeline again.

When we go to jenkins server and refresh the miltibranch pipeline we should see new branch pipeline created for the new branch feature-123.        

<img src="pics/75-CI-CD-flow-summary.png" width="600" />
<br>
<br>

[⬆ Back to content](#content)



## 76. Develop Code

[⬆ Back to content](#content)

In the earlier lectures, we created a starter project and gave a proper structure to our application.

<img src="pics/76-project-structure-full.png" width="200" />
<br>
<br>

Let us go through the code.

In an ideal case, you should try coding it yourself and come back here to see how We have coded it and compare the solution. Alternatively, we can finish the code walk-through now and then try doing it yourself. Both approaches are great for your hands-on learning.

SBDL/lib/ConfigLoader.py - The ConfigLoader is for loading configurations from the two config files we created. You can see those config files in the conf directory. - conf/sbdl.py and conf/spark.py. The ConfigLoader package creates three functions.

```python
import configparser
from pyspark import SparkConf

# The get_config() function will read the sbdl.conf file, place all the configurations in a python directory, and return it.
# The idea is to read sbdl.conf only once at the start of the application and keep all the configurations in memory so we can use it wherever needed. We do not want to keep reading the sbdl.conf file multiple times. So we load it once in the main method and keep all the configurations in the memory.
# The get_config() also takes the current environment as input. The values for the environment could be local, QA, or prod. The function will read the appropriate section from the sbdl.conf according to the current environment. So when running locally, it will read the configurations from the local section of the sbdl.conf. Similarly, when we are running in QA, it will read a section of the sbdl.conf.
def get_config(env):
    config = configparser.ConfigParser()
    config.read("conf/sbdl.conf")
    conf = {}
    for (key, val) in config.items(env):
        conf[key] = val
    return conf

# The next one is the get_spark_conf(). This guy is similar to the get_config(). But it will read spark.conf file.
# This function creates a SparkConf object and adds all the configurations in SparkConf. We are not keeping the spark.conf values in a Python dictionary. Instead, we are keeping it in the SparkConf object. Why? Because Spark configurations are used only once at the time of creating a SparkSession. And the SparkSession directly uses the SparkConf object. So we are directly loading it into the SparkConf object. You will see it when we look at the code for creating a Spark session.
def get_spark_conf(env):
    spark_conf = SparkConf()
    config = configparser.ConfigParser()
    config.read("conf/spark.conf")

    for (key, val) in config.items(env):
        spark_conf.set(key, val)
    return spark_conf

# The last one is the get_data_filter(). This guy will help us to build a where clause at runtime. What does it mean? We will be loading account data from the hive tables. By default, we will be loading all the records from the account tables. But we want to have the flexibility to configure filter conditions. For example, you may have a requirement to load only those records where active_ind = 1. So, we can have a filter condition in our sbdl.conf file.
# Look at the sbdl.conf file line 4. We have a configuration here. It says, account.filter = active_ind = 1. So the account.filter is the filter name, and active_ind = 1 is the filter condition. Now come back to the ConfigLoader loader. So the get_data_filter() will load the filter condition from the side.conf file and return a string. We will use this string in the where clause while loading the data.
def get_data_filter(env, data_filter):
    conf = get_config(env)
    return "true" if conf[data_filter] == "" else conf[data_filter]
```

SBDL/lib/DataLoader.py - The DataLoader will load data and create data frames. We have six functions here. We have three tables to load. So we have two sets of functions for each table.

```python
from lib import ConfigLoader

# We have three functions to define a schema for all three tables.
# Whenever I need a schema for the account table, I can call this function. The same goes for the other two tables; we have get_schema() functions for all three tables.
def get_account_schema():
    schema = """load_date date,active_ind int,account_id string,
        source_sys string,account_start_date timestamp,
        legal_title_1 string,legal_title_2 string,
        tax_id_type string,tax_id string,branch_code string,country string"""
    return schema


def get_party_schema():
    schema = """load_date date,account_id string,party_id string,
    relation_type string,relation_start_date timestamp"""
    return schema


def get_address_schema():
    schema = """load_date date,party_id string,address_line_1 string,
    address_line_2 string,city string,postal_code string,
    country_of_address string,address_start_date date"""
    return schema

# Look at the last three functions. read_accounts, read_parties and read_address
# The read_accounts() code is super simple and works using the enable_hive argument. In the QA and PROD environment, the enable_hive will be true, and we will read data from the hive table. I will also load the filter condition from the config file using the get_data_filter() function. Then I will apply it in the where clause. We will not have the hive database in the local environment, so the enable_hive will be false. And we will load the test data from the CSV file. This approach allows me to run my application locally and in QA and PROD environments.
# The read_parties() will read from the parties table, and the read_address() will read from the address table. These functions will read the data, create a dataframe and return it.
def read_accounts(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "account.filter")
    if enable_hive:
        return spark.sql("select * from " + hive_db + ".accounts").where(runtime_filter)
    else:
        return spark.read \
            .format("csv") \
            .option("header", "true") \
            .schema(get_account_schema()) \
            .load("test_data/accounts/") \
            .where(runtime_filter)


def read_parties(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "party.filter")
    if enable_hive:
        return spark.sql("select * from " + hive_db + ".parties").where(runtime_filter)
    else:
        return spark.read \
            .format("csv") \
            .option("header", "true") \
            .schema(get_party_schema()) \
            .load("test_data/parties/") \
            .where(runtime_filter)


def read_address(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "address.filter")
    if enable_hive:
        return spark.sql("select * from " + hive_db + ".party_address").where(runtime_filter)
    else:
        return spark.read \
            .format("csv") \
            .option("header", "true") \
            .schema(get_address_schema()) \
            .load("test_data/party_address/") \
            .where(runtime_filter)
```

SBDL/lib/Transformations.py - The Transformations package is home to all the transformations. We have to sever transformation functions here. The transformations are the core of business logic. Almost all the main work is done here. You may have to spend some time to fully understand the transformation's logic. However, let me give you a quick walk-through.

Transformations.py

```python
from pyspark.sql.functions import struct, lit, col, array, when, isnull, filter, current_timestamp, date_format, expr, \
    collect_list

# The first function is the get_insert_operation(). This one is super simple. It creates a triplet of three values. operation, NewValue, OldValue. We must send all the data elements as a triple of these three. So I created a function so I don't have to code the triplet creation all over the place.
def get_insert_operation(column, alias):
    return struct(lit("INSERT").alias("operation"),
                  column.alias("newValue"),
                  lit(None).alias("oldValue")).alias(alias)

# We have three transformation functions for the three tables. get_contract(), get_relations() and get_address().
# get_contract() looks complex, but it is not. The main purpose of this function is to take the account dataframe and convert it into a dataframe of triplets for account fields.
# We have some null handling complexities with the contract_title, and that's why it looks complex. But I am sure if you spend some time with the code, you can understand how it is done.
def get_contract(df):
    contract_title = array(when(~isnull("legal_title_1"),
                                struct(lit("lgl_ttl_ln_1").alias("contractTitleLineType"),
                                       col("legal_title_1").alias("contractTitleLine")).alias("contractTitle")),
                           when(~isnull("legal_title_2"),
                                struct(lit("lgl_ttl_ln_2").alias("contractTitleLineType"),
                                       col("legal_title_2").alias("contractTitleLine")).alias("contractTitle"))
                           )

    contract_title_nl = filter(contract_title, lambda x: ~isnull(x))

    tax_identifier = struct(col("tax_id_type").alias("taxIdType"),
                            col("tax_id").alias("taxId")).alias("taxIdentifier")

    return df.select("account_id", get_insert_operation(col("account_id"), "contractIdentifier"),
                     get_insert_operation(col("source_sys"), "sourceSystemIdentifier"),
                     get_insert_operation(col("account_start_date"), "contactStartDateTime"),
                     get_insert_operation(contract_title_nl, "contractTitle"),
                     get_insert_operation(tax_identifier, "taxIdentifier"),
                     get_insert_operation(col("branch_code"), "contractBranchCode"),
                     get_insert_operation(col("country"), "contractCountry"),
                     )

# get_relations() will take the party dataframe and create triplets for the party fields.
def get_relations(df):
    return df.select("account_id", "party_id",
                     get_insert_operation(col("party_id"), "partyIdentifier"),
                     get_insert_operation(col("relation_type"), "partyRelationshipType"),
                     get_insert_operation(col("relation_start_date"), "partyRelationStartDateTime")
                     )

# The get_address takes an address dataframe and packages all the fields into the party address struct. Then we use the get_insert_operation() function to convert the partyAddress into a tripplet.
def get_address(df):
    address = struct(col("address_line_1").alias("addressLine1"),
                     col("address_line_2").alias("addressLine2"),
                     col("city").alias("addressCity"),
                     col("postal_code").alias("addressPostalCode"),
                     col("country_of_address").alias("addressCountry"),
                     col("address_start_date").alias("addressStartDate")
                     )

    return df.select("party_id", get_insert_operation(address, "partyAddress"))

# Then we have two functions to join data frames. join_party_address and join_contract_party. Both are simple.
# The join_contract_party() is a simple join operation. The join_party_address() is a little complex. And the complexity is to collect multiple parties for a single account and create a list. So we group by account_id and use the collect_list() to create a list of all parties by the account_id.
def join_party_address(p_df, a_df):
    return p_df.join(a_df, "party_id", "left_outer") \
        .groupBy("account_id") \
        .agg(collect_list(struct("partyIdentifier",
                                 "partyRelationshipType",
                                 "partyRelationStartDateTime",
                                 "partyAddress"
                                 ).alias("partyDetails")
                          ).alias("partyRelations"))


def join_contract_party(c_df, p_df):
    return c_df.join(p_df, "account_id", "left_outer")


# The last function is the apply_header() function. This function takes a final dataframe and adds an event header to each record. Looks like a lot of complex code, but it is not. You may have to spend some time reading and investigating the code to understand how we achieve the requirements. But it should be reasonably easy to understand it.
def apply_header(spark, df):
    header_info = [("SBDL-Contract", 1, 0), ]
    header_df = spark.createDataFrame(header_info) \
        .toDF("eventType", "majorSchemaVersion", "minorSchemaVersion")

    event_df = header_df.hint("broadcast").crossJoin(df) \
        .select(struct(expr("uuid()").alias("eventIdentifier"),
                       col("eventType"), col("majorSchemaVersion"), col("minorSchemaVersion"),
                       lit(date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ssZ")).alias("eventDateTime")
                       ).alias("eventHeader"),
                array(struct(lit("contractIdentifier").alias("keyField"),
                             col("account_id").alias("keyValue")
                             )).alias("keys"),
                struct(col("contractIdentifier"),
                       col("sourceSystemIdentifier"),
                       col("contactStartDateTime"),
                       col("contractTitle"),
                       col("taxIdentifier"),
                       col("contractBranchCode"),
                       col("contractCountry"),
                       col("partyRelations")
                       ).alias("payload")
                )

    return event_df
```

SBDL/lib/Utils.py - And the Utils package for anything else that doesn't fit into the other packages.

```python
from pyspark.sql import SparkSession
from lib.ConfigLoader import get_spark_conf

# This function creates a Spark Session. I have two scenarios for creating Spark Session. Create Spark Session for the local environment Create Spark Session for the QA or PROD environments For local, I will set the master as local and log4j.properties from the current directory. That's the only difference. The master configuration will come from the spark-submit command line for all other environments. So we do not set anything for the master. It will be automatically picked from the spark-submit command line. Similarly, log4j.properties will also come from the spark-submit command line option. You should also notice the get_spark_conf() function here. We defined this function in the ConfigLoader and are using it here. This function will load Spark Session configurations from the spark.conf file and use it to create the Spark Session.
def get_spark_session(env):
    if env == "LOCAL":
        return SparkSession.builder \
            .config(conf=get_spark_conf(env)) \
            .config('spark.sql.autoBroadcastJoinThreshold',-1) \
            .config('spark.sql.adaptive.enabled','false') \
            .config('spark.driver.extraJavaOptions',
                    '-Dlog4j.configuration=file:log4j.properties') \
            .master("local[2]") \
            .enableHiveSupport() \
            .getOrCreate()
    else:
        return SparkSession.builder \
            .config(conf=get_spark_conf(env)) \
            .enableHiveSupport() \
            .getOrCreate()
```

Now let's move to the logger. The logger is standard code except for the project name. It doesn't change and remains the same for almost all the Spark projects. We only change the project name for the logger. So nothing much to talk about here.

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

Now let's go to the main method and see how everything is stitched together. The main code starts by creating a spark session. I am using Utils.get_spark_session() function to create the Spark session.

Then I create the logger. The logger requires a Spark session. So I cannot create the logger before I create the Spark session.

The next step is to read the account dataframe and transform it.

Then we read the parties and transform them.

The next step is to read the address and transform it.

So we read all three tables and transformed them individually. Then we start joining them. We will join the party and address it together.

The next step is to bring in the accounts and join them also. The data_df creates the payload.

Finally, we call the apply_header() function to add the event header over the data_df. The final_df is the dataframe having everything we need. And this is what I am going to send to the Kafka topic.

Kafka takes a key/value pair. I mean, you cannot send a 10-column dataframe to Kafka. To send a dataframe to Kafka, it must be a two-column dataframe. The first column must be a key, and the second field should be a value. Kafka accepts only key/value dataframe. So we will convert the final_df into a key/value dataframe. Use the select statement and take only two fields. I will take contractIdentifier.newValue and call it the key. Then I will take everything using the * and package it into a struct(). The value should go to Kafka as a JSON. So we will use the two json function and convert the value column into a JSON string. 

The kafka_kv_df is a two column dataframe. We have a key, and the rest of the fields are converted into a JSON string. That's the trick for sending a dataframe to Kafka.


```python
import sys
import uuid

from pyspark.sql.functions import struct, col, to_json

from lib import ConfigLoader, Utils, DataLoader, Transformations
from lib.logger import Log4j

if __name__ == '__main__':

    if len(sys.argv) < 3:
        print("Usage: sbdl {local, qa, prod} {load_date} : Arguments are missing")
        sys.exit(-1)

    job_run_env = sys.argv[1].upper()
    load_date = sys.argv[2]
    job_run_id = "SBDL-" + str(uuid.uuid4())

    print("Initializing SBDL Job in " + job_run_env + " Job ID: " + job_run_id)
    conf = ConfigLoader.get_config(job_run_env)
    enable_hive = True if conf["enable.hive"] == "true" else False
    hive_db = conf["hive.database"]

    print("Creating Spark Session")
    # creating a spark session
    spark = Utils.get_spark_session(job_run_env)

    # create logger
    logger = Log4j(spark)

    # read the account dataframe and transform it
    logger.info("Reading SBDL Account DF")
    accounts_df = DataLoader.read_accounts(spark, job_run_env, enable_hive, hive_db)
    contract_df = Transformations.get_contract(accounts_df)

    # read the parties and transform them
    logger.info("Reading SBDL Party DF")
    parties_df = DataLoader.read_parties(spark, job_run_env, enable_hive, hive_db)
    relations_df = Transformations.get_relations(parties_df)

    # read the address and transform it
    logger.info("Reading SBDL Address DF")
    address_df = DataLoader.read_address(spark, job_run_env, enable_hive, hive_db)
    relation_address_df = Transformations.get_address(address_df)

    # join the party and address it together
    logger.info("Join Party Relations and Address")
    party_address_df = Transformations.join_party_address(relations_df, relation_address_df)

    # bring in the accounts and join them also
    logger.info("Join Account and Parties")
    # data_df creates the payload.
    data_df = Transformations.join_contract_party(contract_df, party_address_df)

    # call the apply_header() function to add the event header over the data_df
    logger.info("Apply Header and create Event")
    # final_df is the dataframe having everything we need
    # And this is what I am going to send to the Kafka topic.
    final_df = Transformations.apply_header(spark, data_df)
    logger.info("Preparing to send data to Kafka")
    # So we will convert the final_df into a key/value dataframe.
    # Kafka accepts only key/value dataframe.
    # Take contractIdentifier.newValue and call it the key.
    # Then take everything using the * and package it into a struct(). 
    # The value should go to Kafka as a JSON.
    # We use the two json function and convert the value column into a JSON string.
    # The kafka_kv_df is a two column dataframe.
    # We have a key, and the rest of the fields are converted into a JSON string
    # That's the trick for sending a dataframe to Kafka.
    kafka_kv_df = final_df.select(col("payload.contractIdentifier.newValue").alias("key"),
                                  to_json(struct("*")).alias("value"))
    input("Press Any Key")
    # kafka_kv_df.write.format("noop").mode("overwrite").save("test_data\noop")

    # Keep it in vault or other secure place, authorize application to extract it from there
    api_key = conf["kafka.api_key"]
    api_secret = conf["kafka.api_secret"]

    kafka_kv_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
        .option("topic", conf["kafka.topic"]) \
        .option("kafka.security.protocol", conf["kafka.security.protocol"]) \
        .option("kafka.sasl.jaas.config", conf["kafka.sasl.jaas.config"].format(api_key, api_secret)) \
        .option("kafka.sasl.mechanism", conf["kafka.sasl.mechanism"]) \
        .option("kafka.client.dns.lookup", conf["kafka.client.dns.lookup"]) \
        .save()

    logger.info("Finished sending data to Kafka")
```

We are still left with the details of how to send the kafka_kv_df to Kafka and how to write unit test cases.

And I will cover these two items in a separate lecture.

[⬆ Back to content](#content)



## 77. Write Test Cases

[⬆ Back to content](#content)

What is unit testing? 

What do we do in Unit Testing? 

What do we do in Unit Testing?

Let's start with the first question. In software development, we write our code as reusable functions.

In Section 13 Capstone Project\SBDL\lib\ConfigLoader.py we have 3 functions. 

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

Each function is a unit of application code. I can call these functions, and they should work independently. And that's why we consider a function the smallest unit of the application.

But how do we test it? We must write code to call the function and pass the required argument to the function.

The function will do the following. Read the sbdl.conf Create a Python dictionary Add all the configurations as key/value pairs in the dictionary and return the dictionary. And I will get the dictionary in the conf variable - conf = egtconfig("LOCAL")

```python
def get_config(env):
    config = configparser.ConfigParser()
    config.read("conf/sbdl.conf")
    conf = {}
    for (key, val) in config.items(env):
        conf[key] = val
    return conf
```

But we want to test whether the conf dictionary has correct values from the sbdl.conf file. How do I test it? I can print the conf object. And it will show me an output like this.

```json
{
'enable.hive': 'false',
'hive.database': 'null',
'account.filter': 'active_ind = 1',
'kafka.topic': 'sbdl_kafka_cloud',
'kafka.security.protocol': 'SASL_SSL'
}
```

Now I can see the output and verify it. We can open the sbdl.conf file and verify all the values are coming correctly from the file. Let me compare one value. Look at the kafka.topic. What is the value of this configuration - sbdl_kafka_cloud

Now go to the Section 13 Capstone Project\SBDL\conf\sbdl.conf file and look at the Kafka.topic value in the local section (line 7) - "kafka.topic = sbdl_kafka_cloud". It matches. The exact value comes in the output. So my function is to read the configurations correctly from the file.

But I am still not done. I tested reading from the local section. Let me test one more scenario. Here is the code for the second scenario. This time, I want to call the function for QA environmnet. Let's see if it is reading QA configurations or local environment configurations.

```python
conf = get_config("QA")
print(conf)
```

Here is the output.

```json
{
'enable.hive': 'true', 
'hive.database': 'sbdl_db_qa',
'account.filter': 'active_ind = 1',
'kafka.topic': 'sbdl_kafka_cloud',
'kafka.security.protocol': 'SASL_SSL'
}
```

This time, we will check the hive.database value. In Section 13 Capstone Project\SBDL\conf\sbdl.conf (line 17) - "hive.database = sbdl_db_qa". The hive.database value was null for the local. But for QA, it comes correctly from the file's QA section.

Now we feel confident about my function. We tested two scenarios for my get_config(), and both worked as expected. And that should be enough to give us confidence that our function is doing what it is expected to do. All this activity is known as unit testing.

I tested one unit of my code, and I tested it using two test scenarios. But I have done manual unit testing. Can we automate it? Can I write code to test my function? Yes, you can do that. Let's try coding it.

Here is the code for my first test scenario.

```python
conf = get_config("LOCAL")
assert conf["kafka.topic"] == "sbdl_kafka_cloud"
```

And here is the code for the second scenario.

```python
conf = get_config("QA")
assert conf["hive.database"] == "sbdl_db_qa"
```

So what we are doing? We are calling my function to get the Python dictionary. The result comes in the conf variable. We were doing the same in the manual testing also. But in manual testing, I will print the result and manually see it myself. Then I will compare it with the value in the local section of the sbdl.conf file. But in automation testing, I will use the assert statement in automation testing to compare the returned value with the expected value. The assert statement will pass If both the values are the same and throw an error if they are different. The assert statement is like an if/else statement. If the condition is true, do nothing; else, raise an error. That's how you can write code to test your functions. And this approach is known as automation of unit test cases or automated unit testing. 

I gave you a raw example to understand the idea. But to do this properly, you will need to use a unit testing framework. We have many unit testing frameworks, but PyTest is the most popular. So let's talk a little about PyTest and implement these two scenarios using the pytest.

Using PyTest can be done in the following steps. 

1. Create a test file 
2. Import the pytest package
3. Create a Pytest fixture
4. Create Pytest functions

Let's try doing all of this step by step. The first step is to create a test file so you can write all your test scenarios in the file. The test file is nothing but a python file. So let me create a new Python file for my project.

In Section 13 Capstone Project\SBDL\test_pytest_sbdl.py file we have all test connected with this scenarion. The name is important. A pytest file name must start with test_or end with _test.py. You can give whatever name you want, but the file name should have a test at the beginning or end.

The pytest framework automatically discovers your test cases by looking at your project's file names. So the test file name must follow a rule to help the pytest framework identify the correct files.

Section 13 Capstone Project\SBDL\test_pytest_sbdl.py

```python
# import rquired libraries
import pytest
from lib.ConfigLoader import get_config
from lib.Utils import get_spark_session

# '@' means that the code is a fixcture for test case and not a regular function
# A fixture is used to provide a fixed baseline for tests, such as a Spark session or test data.
# Now, whenever I need a spark Session, I will use this fixture. I don't have to create Spark Session again for any test case.
@pytest.fixture(scope='session')
def spark():
    return get_spark_session("LOCAL")

# This is how we implement our unit test case.
def test_get_config():
    # We are calling get_config("LOCAL"), which returns a conf_local Python dictionary.
    conf_local = get_config("LOCAL")
    # Then we are again calling get_config("QA"). It will read the QA section of the configuration and return the results in the conf_qa.
    conf_qa = get_config("QA")
    # Assert statements
    # The first assert statement compares one configuration from the local section.
    assert conf_local["kafka.topic"] == "sbdl_kafka_cloud"
    # Second assertion is to verify a configuration from the QA section.
    assert conf_qa["hive.database"] == "sbdl_db_qa"
```

In Section 13 Capstone Project\SBDL\lib\DataLoader.py we have six functions. We want to test these functions also. So let me show you a new test case for the read_accounts() function. 

This function reads the account data and returns a dataframe.

```python
def read_accounts(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "account.filter")
    if enable_hive:
        return spark.sql("select * from " + hive_db + ".accounts").where(runtime_filter)
    else:
        return spark.read \
            .format("csv") \
            .option("header", "true") \
            .schema(get_account_schema()) \
            .load("test_data/accounts/") \
            .where(runtime_filter)
```

Create a new unit test case for this function in test_pytest_sbdl.py.

Section 13 Capstone Project\SBDL\test_pytest_sbdl.py

```python
# import rquired libraries
import pytest
from lib.ConfigLoader import get_config
from lib.Utils import get_spark_session

# The pytest fixture is a technique to create reusable data or configurations.
# This fixture creates and returns a spark session.
# We need this fixture in our test case. So, in our test_read_accounts() function, I will ask pytest to pass the spark fixture as an argument.
@pytest.fixture(scope='session')
def spark():
    return get_spark_session("LOCAL")


# When I run the test_read_accounts(), the pytest framework will know I need a spark fixture.
# So it will call the spark() fixture function, take the return value, and pass it here.
def test_read_accounts(spark):
    accounts_df = DataLoader.read_accounts(spark, "LOCAL", False, None)
    assert accounts_df.count() == 8
```

It is a super simple test case.I am calling DataLoader.read_accounts() function with all the necessory arguments. If the fuction works correctly, I will give me accounts_df. I know I have eight records in my accounts test file. So I assert the accounts_df.count() == 8. If I get eight records, I am sure my read_accounts() function leads the data correctly. 

And that's a super simple test case. You can write a more complex test case to verify all the records. We will go true one such test case in a minute. But let's keep this test case as simple as validating the record count. The record count is good enough to verify my function is working as expected.

Let's create a test case for read_parties().


```python
# import rquired libraries
import pytest
from lib.ConfigLoader import get_config
from lib.Utils import get_spark_session

# fixture is for def test_read_parties_row() function.
# We manually created a list of 11 rows. We know that if the function reads all the rows correctly, I should match with the expected_party_rows.
@pytest.fixture(scope='session')
def expected_party_rows():
    return [Row(load_date=date(2022, 8, 2), account_id='6982391060',
                party_id='9823462810', relation_type='F-N', relation_start_date=datetime(2019, 7, 29, 6, 21, 32)),
            Row(load_date=date(2022, 8, 2), account_id='6982391061', party_id='9823462811', relation_type='F-N',
                relation_start_date=datetime(2018, 8, 31, 5, 27, 22)),
            Row(load_date=date(2022, 8, 2), account_id='6982391062', party_id='9823462812', relation_type='F-N',
                relation_start_date=datetime(2018, 8, 25, 15, 50, 29)),
            Row(load_date=date(2022, 8, 2), account_id='6982391063', party_id='9823462813', relation_type='F-N',
                relation_start_date=datetime(2018, 5, 11, 7, 23, 28)),
            Row(load_date=date(2022, 8, 2), account_id='6982391064', party_id='9823462814', relation_type='F-N',
                relation_start_date=datetime(2019, 6, 6, 14, 18, 12)),
            Row(load_date=date(2022, 8, 2), account_id='6982391065', party_id='9823462815', relation_type='F-N',
                relation_start_date=datetime(2019, 5, 4, 5, 12, 37)),
            Row(load_date=date(2022, 8, 2), account_id='6982391066', party_id='9823462816', relation_type='F-N',
                relation_start_date=datetime(2019, 5, 15, 10, 39, 29)),
            Row(load_date=date(2022, 8, 2), account_id='6982391067', party_id='9823462817', relation_type='F-N',
                relation_start_date=datetime(2018, 5, 16, 9, 53, 4)),
            Row(load_date=date(2022, 8, 2), account_id='6982391068', party_id='9823462818', relation_type='F-N',
                relation_start_date=datetime(2017, 11, 27, 1, 20, 12)),
            Row(load_date=date(2022, 8, 2), account_id='6982391067', party_id='9823462820', relation_type='F-S',
                relation_start_date=datetime(2017, 11, 20, 14, 18, 5)),
            Row(load_date=date(2022, 8, 2), account_id='6982391067', party_id='9823462821', relation_type='F-S',
                relation_start_date=datetime(2018, 7, 19, 18, 56, 57))]

# The pytest fixture is a technique to create reusable data or configurations.
# This fixture creates and returns a spark session.
# We need this fixture in our test case. So, in our test_read_accounts() function, I will ask pytest to pass the spark fixture as an argument.
@pytest.fixture(scope='session')
def spark():
    return get_spark_session("LOCAL")

# We are reading the parties' data files to create a dataframe.
# Then I use the collect() action to bring all the rows back to the python list.
# So the actual_party_rows is the list of rows returned by the read_parties() function.
def test_read_parties_row(spark, expected_party_rows):
    actual_party_rows = DataLoader.read_parties(spark, "LOCAL", False, None).collect()
    # compare it with the expected party rows. If that works, I know; my function is working as expected.
    assert expected_party_rows == actual_party_rows
```

We created the test_read_parties_row() function. This function takes two fixtures. The first is the spark session, and the second is the expected_party_rows. We already created a spark session fixture. The expected_party_rows rows fixture is not yet ready, but that's fine.

Quick summarize:

Creating unit test cases is all about creating test functions. So we choose our code and think about it to understand how to test the functionality. In most cases, it will compare actual and expected results. And then, we write code to implement that test. You can use the pytest framework for doing all this. Pytest allows you to define your test cases as test functions. You can also define a pytest fixture to create the expected data set and spark session. The framework will automatically pass the fixture to your test function.

Now let me add two more final ideas to unit testing:
1. Store expected results in files
2. Use the chispa framework to compare dataframe

The first one is simple. Let me explain it with an example. Go to the Transformations package in the lib folder - Section 13 Capstone Project\SBDL\lib\Transformations.py. Look for the get_contract() function. 

```python
def get_contract(df):
    contract_title = array(when(~isnull("legal_title_1"),
                                struct(lit("lgl_ttl_ln_1").alias("contractTitleLineType"),
                                       col("legal_title_1").alias("contractTitleLine")).alias("contractTitle")),
                           when(~isnull("legal_title_2"),
                                struct(lit("lgl_ttl_ln_2").alias("contractTitleLineType"),
                                       col("legal_title_2").alias("contractTitleLine")).alias("contractTitle"))
                           )

    contract_title_nl = filter(contract_title, lambda x: ~isnull(x))

    tax_identifier = struct(col("tax_id_type").alias("taxIdType"),
                            col("tax_id").alias("taxId")).alias("taxIdentifier")

    return df.select("account_id", get_insert_operation(col("account_id"), "contractIdentifier"),
                     get_insert_operation(col("source_sys"), "sourceSystemIdentifier"),
                     get_insert_operation(col("account_start_date"), "contactStartDateTime"),
                     get_insert_operation(contract_title_nl, "contractTitle"),
                     get_insert_operation(tax_identifier, "taxIdentifier"),
                     get_insert_operation(col("branch_code"), "contractBranchCode"),
                     get_insert_operation(col("country"), "contractCountry"),
                     )

```

This function takes an account dataframe, applies all these transformations we defined here, and returns the result. We want to test this function.

How to do it? The idea is simple. Compare the actual result with the expected result. If both match, you are good to pass the test case. But you need the actual result and the expected result. I have already prepared the expected result. Go to Section 13 Capstone Project\SBDL\test_data\results\contract_df.json file.

```json
{"account_id":"6982391060","contractIdentifier":{"operation":"INSERT","newValue":"6982391060"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"COH"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-03-24T13:56:45.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Tiffany Riley"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"Matthew Davies"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"ZLCK91795330413525"}},"contractBranchCode":{"operation":"INSERT","newValue":"ACXMGBA5"},"contractCountry":{"operation":"INSERT","newValue":"Mexico"}}
{"account_id":"6982391061","contractIdentifier":{"operation":"INSERT","newValue":"6982391061"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"ADS"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-07-19T11:24:49.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Garcia and Sons"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"Taylor Guzman"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"CADU39916151090321"}},"contractBranchCode":{"operation":"INSERT","newValue":"SHJFGBML"},"contractCountry":{"operation":"INSERT","newValue":"United States"}}
{"account_id":"6982391067","contractIdentifier":{"operation":"INSERT","newValue":"6982391067"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-08-29T17:18:59.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Acosta Inc"},{"contractTitleLineType":"lgl_ttl_ln_2","contractTitleLine":"David Walker"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"UJLN20870916345792"}},"contractBranchCode":{"operation":"INSERT","newValue":"WZTEGBTG"},"contractCountry":{"operation":"INSERT","newValue":"Canada"}}
{"account_id":"6982391064","contractIdentifier":{"operation":"INSERT","newValue":"6982391064"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"ADS"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-03-28T15:47:43.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Allen Group"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"CPR","taxId":"WJMX61093523376960"}},"contractBranchCode":{"operation":"INSERT","newValue":"OCCKGB65"},"contractCountry":{"operation":"INSERT","newValue":"Canada"}}
{"account_id":"6982391065","contractIdentifier":{"operation":"INSERT","newValue":"6982391065"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"COR"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-06-30T22:33:19.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Austin Miles"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"TYAB75470638120665"}},"contractBranchCode":{"operation":"INSERT","newValue":"XCVKGB49"},"contractCountry":{"operation":"INSERT","newValue":"Canada"}}
{"account_id":"6982391066","contractIdentifier":{"operation":"INSERT","newValue":"6982391066"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2017-08-25T03:00:00.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Miss Lisa Lee"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"SSP","taxId":"WFDP61047142851240"}},"contractBranchCode":{"operation":"INSERT","newValue":"CVYEGBJC"},"contractCountry":{"operation":"INSERT","newValue":"United States"}}
{"account_id":"6982391062","contractIdentifier":{"operation":"INSERT","newValue":"6982391062"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"CML"},"contactStartDateTime":{"operation":"INSERT","newValue":"2017-09-24T08:14:17.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Theresa Mays"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"CPR","taxId":"WTUP76582369402245"}},"contractBranchCode":{"operation":"INSERT","newValue":"XCVKGB49"},"contractCountry":{"operation":"INSERT","newValue":"Canada"}}
{"account_id":"6982391068","contractIdentifier":{"operation":"INSERT","newValue":"6982391068"},"sourceSystemIdentifier":{"operation":"INSERT","newValue":"BDL"},"contactStartDateTime":{"operation":"INSERT","newValue":"2018-05-11T15:24:57.000+05:30"},"contractTitle":{"operation":"INSERT","newValue":[{"contractTitleLineType":"lgl_ttl_ln_1","contractTitleLine":"Amanda Martin"}]},"taxIdentifier":{"operation":"INSERT","newValue":{"taxIdType":"EIN","taxId":"JDPX30428146546118"}},"contractBranchCode":{"operation":"INSERT","newValue":"ACXMGBA5"},"contractCountry":{"operation":"INSERT","newValue":"Mexico"}}
```

This is my expected result. I did manual testing, verified the result, and found it correct. So I captured the correct results and saved them here in this file. We will use this expected result to create automated unit testing.

Go back to your test file and create a fixture for the expected result. We will paste it here because the code is a little lengthy.

We define a schema and read the expected result from the data file.

```python
@pytest.fixture(scope='session')
def expected_contract_df(spark):
    schema = StructType([StructField('account_id', StringType()),
                         StructField('contractIdentifier',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue', StringType()),
                                                 StructField('oldValue', NullType())])),
                         StructField('sourceSystemIdentifier',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue', StringType()),
                                                 StructField('oldValue', NullType())])),
                         StructField('contactStartDateTime',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue', TimestampType()),
                                                 StructField('oldValue', NullType())])),
                         StructField('contractTitle',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue',
                                                             ArrayType(StructType(
                                                                 [StructField('contractTitleLineType', StringType()),
                                                                  StructField('contractTitleLine', StringType())]))),
                                                 StructField('oldValue', NullType())])),
                         StructField('taxIdentifier',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue',
                                                             StructType([StructField('taxIdType', StringType()),
                                                                         StructField('taxId', StringType())])),
                                                 StructField('oldValue', NullType())])),
                         StructField('contractBranchCode',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue', StringType()),
                                                 StructField('oldValue', NullType())])),
                         StructField('contractCountry',
                                     StructType([StructField('operation', StringType()),
                                                 StructField('newValue', StringType()),
                                                 StructField('oldValue', NullType())]))])

    return spark.read.format("json").schema(schema).load("test_data/results/contract_df.json")
```

Why do we want to keep the expected_contract_df records in a file and load it from the file? What if we have 500 expected rows? Writing code for creating 500 expected rows will be a lot of code. We can keep those 500 rows in a file and load it to create a fixture. We can even have 5K expected rows in a file. And that's why we prefer keeping expected rows in a file.

So we learned to create expected results fixture. When the result set is large, we should keep it in the file. If it is small, we can even code it in the fixture.

Now let's create a test case for his scenario.

```python
from pyspark.testing.utils import assertDataFrameEqual

def test_get_contract(spark, expected_contract_df):
    accounts_df = DataLoader.read_accounts(spark, "LOCAL", False, None)
    actual_contract_df = Transformations.get_contract(accounts_df)
    assert expected_contract_df.collect() == actual_contract_df.collect()
    # this compare dataframes without saving them i a list and then conparing
    assertDataFrameEqual(expected_contract_df, actual_contract_df, ignoreColumnName=True)
```

We will take the spark and the expected_contract_df fixtures. Then we will use the read_accounts() function to create the accounts_df. Finally, we will call the get_contract() function and pass the accounts_df. The get_contract() will return the actual dataframe. Now we have the actual_contract_df and expected_contract_df. 

How do we compare these two guys? Collect the rows in a list and compare the list. We can use assertDataFrameEqual to avoid using lists.


[⬆ Back to content](#content)



## 78. Working with Kafka integration

[⬆ Back to content](#content)

We finished almost all the coding of the project requirements. However, the last step of the project is to send the final output to a Kafka topic.

In Section 13 Capstone Project\SBDL\main.py, line 58 we created a kafka_kv_df, and now you want to send this dataframe to the Kafka topic. 

We already know some basics of sending data to Kafka. Kafka accepts only key/value records.

So if we want to send data to Kafka, you must create a dataframe with only two columns. The first column name must be key, and the second column name should be valued. That's a mandatory requirement.

And we have already prepared our dataframe accordingly. Now, all we need to do is to send it to Kafka. But we need a Kafka cluster. You can configure Kafka on your local machine and test your code. But that's a lot of work. And in an actual project, you will have a Kafka cluster running on a remote location, and you should send your data to the remote Kafka cluster.

```python
import sys
import uuid

from pyspark.sql.functions import struct, col, to_json

from lib import ConfigLoader, Utils, DataLoader, Transformations
from lib.logger import Log4j

if __name__ == '__main__':

    if len(sys.argv) < 3:
        print("Usage: sbdl {local, qa, prod} {load_date} : Arguments are missing")
        sys.exit(-1)

    job_run_env = sys.argv[1].upper()
    load_date = sys.argv[2]
    job_run_id = "SBDL-" + str(uuid.uuid4())

    print("Initializing SBDL Job in " + job_run_env + " Job ID: " + job_run_id)
    conf = ConfigLoader.get_config(job_run_env)
    enable_hive = True if conf["enable.hive"] == "true" else False
    hive_db = conf["hive.database"]

    print("Creating Spark Session")
    spark = Utils.get_spark_session(job_run_env)

    logger = Log4j(spark)

    logger.info("Reading SBDL Account DF")
    accounts_df = DataLoader.read_accounts(spark, job_run_env, enable_hive, hive_db)
    contract_df = Transformations.get_contract(accounts_df)

    logger.info("Reading SBDL Party DF")
    parties_df = DataLoader.read_parties(spark, job_run_env, enable_hive, hive_db)
    relations_df = Transformations.get_relations(parties_df)

    logger.info("Reading SBDL Address DF")
    address_df = DataLoader.read_address(spark, job_run_env, enable_hive, hive_db)
    relation_address_df = Transformations.get_address(address_df)

    logger.info("Join Party Relations and Address")
    party_address_df = Transformations.join_party_address(relations_df, relation_address_df)

    logger.info("Join Account and Parties")
    data_df = Transformations.join_contract_party(contract_df, party_address_df)

    logger.info("Apply Header and create Event")
    final_df = Transformations.apply_header(spark, data_df)
    logger.info("Preparing to send data to Kafka")
    kafka_kv_df = final_df.select(col("payload.contractIdentifier.newValue").alias("key"),
                                  to_json(struct("*")).alias("value"))
    input("Press Any Key")
    # kafka_kv_df.write.format("noop").mode("overwrite").save("test_data\noop")

    # Keep it in vault or other secure place, authorize application to extract it from there
    api_key = conf["kafka.api_key"]
    api_secret = conf["kafka.api_secret"]

    kafka_kv_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
        .option("topic", conf["kafka.topic"]) \
        .option("kafka.security.protocol", conf["kafka.security.protocol"]) \
        .option("kafka.sasl.jaas.config", conf["kafka.sasl.jaas.config"].format(api_key, api_secret)) \
        .option("kafka.sasl.mechanism", conf["kafka.sasl.mechanism"]) \
        .option("kafka.client.dns.lookup", conf["kafka.client.dns.lookup"]) \
        .save()

    logger.info("Finished sending data to Kafka")
```

So let's follow the same approach. We will create a Kafka cluster in the cloud and send data to the same. Go to https://www.confluent.io/.

Click the Get Started Free button. Fill in your details and create a new account. They give you some free credits for 30 days and don't even ask you for credit card details. You can create a free account, use it to create a Kafka cluster, and learn things.

They will send you a verification email and create a free confluent account. Once you have your account, you can go to https://confluent.cloud/ and log in to the Confluent Kafka Cloud platform.

They will take you to the home page. Click this environments button and add cloud environment. Let me call it sbdl-dev. Scroll down and click the Begin Configuration. I will choose the free option. But you can even choose the paid option because you have free credits. They will charge you for the free credits. The next step is to choose a cloud platform. All are the same. Let me choose Azure. Then you must choose a cloud region. Let me choose the Singapore region because that will be close to me. Enable it. That's all, done.

Now you can take a tutorial or go ahead and create a cluster. Let me create a cluster on my own. I will go with the basic cluster because I am not going to send a lot of data. Choose the cloud and the region. Choose region closer to you and availability: single zone

Change the cluster name. Let me call it sbdl-dev-cluster and launch the cluster. That's all, we are done.

Great! So you are now on your cluster home page. You can create a Kafka topic and do a few other things from here. We want to create one Kafka topic for our application so we can send data.

Click the topic menu and create a topic. Give a name to your topic - sbdl-kafka-cloud, partitions: 6

Default values for partitions and other things are acceptable to us. So hit the Create with defaults button. We are almost done setting up a Kafka cluster and creating a topic. Now we want to send our dataframe to this topic. 

Click the Data Integration menu, and you will see different language clients. Kafka supports all these languages to interact with the Kafka cluster. We want to send data from the PySpark program. But internally, it is Java. PySpark code internally calls Java APIs. So choose the Java language from the list. And they will show you all the details. So what are all the details we got?

- bootstrap.servers
- security.protocol
- sasl.jaas.config
- sasl.mechanism
- client.DNS.lookup
- session.timeout.ms
- and acks

And some more details about the Schema Registry. We are not planning to use Schema Registry, so you can ignore those details. But all other details are essential. We will copy all these details and keep them in our config file.

Go back to your project and open the sbdl.conf file. We have configuration for all the required values and pasted it here.

Make sure you copy the correct values for your cluster and paste them here correctly.

```python
[LOCAL]
enable.hive = false
hive.database = null
account.filter = active_ind = 1
party.filter =
address.filter =
# kafka configs start
# If you created a topic with a different name, you must change it here.
kafka.topic = sbdl_kafka_cloud
# Copy your Kafka.bootstrap.servers value from the webpage and replace it here.
kafka.bootstrap.servers = pkc-4j8dq.southeastasia.azure.confluent.cloud:9092
# Kafka.security.protocol remains the same for everyone.
kafka.security.protocol = SASL_SSL
# kafka.sasl.mechanism will also remain the same.
kafka.sasl.mechanism = PLAIN
# kafka.client.DNS.lookup will be the same for everyone.
kafka.client.dns.lookup = use_all_dns_ips
# kafka.sasl.jaas.config will also remain the same for everyone.
# Only the username and password will change.
# I placed the username and password with a placeholder.
kafka.sasl.jaas.config = org.apache.kafka.common.security.plain.PlainLoginModule required username='{}' password='{}';
# The last two things are kafka.api_key and kafka.api_secret.
# Go back to your Confluent web page. You will see a button for Create Kafka Cluster API Key.
kafka.api_key = S5R6XQ67ENKF7JUM
kafka.api_secret = gs37/I3xWlpjxe8ZrG60q0dIZQKYmmUAcQ0HPdi9ntuhs365mW3opAVWUZqwi5Bi
# kafka configs end
```

You can go back to the page and click the download and continue button. They will send you a file with all these details. But we already copied it, so there is nothing to worry about.

That's all your preparation work. Come back to your project, and look at the sbdl.conf file. I have all the Kafka configuration details save here in the local environment section But we also have QA and PROD sections.

The idea is to get the QA Kafka cluster details and keep them in the QA section. Similarly, you can collect the PROD Kafka cluster details and keep them in the PROD section.

Now come back to the main method. I have already written code to send the dataframe to Kafka - line 59 - 67.

```python
import sys
import uuid

from pyspark.sql.functions import struct, col, to_json

from lib import ConfigLoader, Utils, DataLoader, Transformations
from lib.logger import Log4j

if __name__ == '__main__':

    if len(sys.argv) < 3:
        print("Usage: sbdl {local, qa, prod} {load_date} : Arguments are missing")
        sys.exit(-1)

    job_run_env = sys.argv[1].upper()
    load_date = sys.argv[2]
    job_run_id = "SBDL-" + str(uuid.uuid4())

    print("Initializing SBDL Job in " + job_run_env + " Job ID: " + job_run_id)
    conf = ConfigLoader.get_config(job_run_env)
    enable_hive = True if conf["enable.hive"] == "true" else False
    hive_db = conf["hive.database"]

    print("Creating Spark Session")
    spark = Utils.get_spark_session(job_run_env)

    logger = Log4j(spark)

    logger.info("Reading SBDL Account DF")
    accounts_df = DataLoader.read_accounts(spark, job_run_env, enable_hive, hive_db)
    contract_df = Transformations.get_contract(accounts_df)

    logger.info("Reading SBDL Party DF")
    parties_df = DataLoader.read_parties(spark, job_run_env, enable_hive, hive_db)
    relations_df = Transformations.get_relations(parties_df)

    logger.info("Reading SBDL Address DF")
    address_df = DataLoader.read_address(spark, job_run_env, enable_hive, hive_db)
    relation_address_df = Transformations.get_address(address_df)

    logger.info("Join Party Relations and Address")
    party_address_df = Transformations.join_party_address(relations_df, relation_address_df)

    logger.info("Join Account and Parties")
    data_df = Transformations.join_contract_party(contract_df, party_address_df)

    logger.info("Apply Header and create Event")
    final_df = Transformations.apply_header(spark, data_df)
    logger.info("Preparing to send data to Kafka")
    kafka_kv_df = final_df.select(col("payload.contractIdentifier.newValue").alias("key"),
                                  to_json(struct("*")).alias("value"))
    input("Press Any Key")
    # kafka_kv_df.write.format("noop").mode("overwrite").save("test_data\noop")

    # Keep it in vault or other secure place, authorize application to extract it from there
    api_key = conf["kafka.api_key"]
    api_secret = conf["kafka.api_secret"]

    # dataframe.write method to get the dataframe writer
    kafka_kv_df.write \
        # setting the format to Kafka
        .format("kafka") \
        # set different options
        .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
        .option("topic", conf["kafka.topic"]) \
        .option("kafka.security.protocol", conf["kafka.security.protocol"]) \
        .option("kafka.sasl.jaas.config", conf["kafka.sasl.jaas.config"].format(api_key, api_secret)) \
        .option("kafka.sasl.mechanism", conf["kafka.sasl.mechanism"]) \
        .option("kafka.client.dns.lookup", conf["kafka.client.dns.lookup"]) \
        # Finally, we call the save() method
        .save()

    logger.info("Finished sending data to Kafka")
```

So writing a data frame is the same. We use the same approach to write a dataframe to disk or Kafka topic. The only difference is in the format and options.

You can set the format to Kafka, give all the Kafka connection details in the options and save it. Spark will write the dataframe to a Kafka topic. The Kafka format is not available in the default Spark packages. I will need a Spark Kafka connector package to make it work.

So, let me go back to the spark.conf. Look at the spark.jars.packages configuration. Do you see the spark-SQL-Kafka connector package? This is mandatory. I configured my application to download and install the spark-SQL-Kafka package from the maven repository. It will happen automatically. I don't have to manually install it.


```python
[LOCAL]
spark.app.name = sbdl-local
# spark.jars.packages configuration
spark.jars.packages = org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
[QA]
spark.app.name = sbdl-qa
spark.jars.packages = org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
spark.executor.cores = 5
spark.executor.memory = 10GB
spark.executor.memoryOverhead = 1GB
spark.executor.instances = 20
spark.sql.shuffle.partitions = 800
[PROD]
spark.app.name = sbdl
spark.jars.packages = org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
spark.executor.cores = 5
spark.executor.memory = 10GB
spark.executor.memoryOverhead = 1GB
spark.executor.instances = 20
spark.sql.shuffle.partitions = 800
```

Run the main method and check the results. Go back to your Kafka cluster. Click the topics link. You will see your topic. Click it. Now go to messages. You should see your message. If not, choose jump to offset in the second lookup. Go to the next box, type 1, and you will see some partitions in the list. Choose any partition, and it will show you messages in that partition. Expand the value, and you can see your JSON data. Great! Once you are done, click the sbdl-dev link at the top.

Once you are done, click the sbdl-dev link at the top. That's your environment name. Now click the three dots and delete your cluster.

We learned how to send data to a Kafka topic. The approach is super simple. Prepare a Key/Value dataframe and send it to Kafka using the dataframe writer API. The format will be Kafka, and you must know the Kafka connection details.

[⬆ Back to content](#content)

## 79. Estimating Resources for Your Application

[⬆ Back to content](#content)

We cannot run your application in production without knowing the resource requirement. We must know the following things before we start our application in production.

- We must know how much CPU capacity is required for your application.
- And similarly, How much memory do we need?

In this lecture, we will try to estimate these values for the SBDL project.

Spark application runs as one driver and multiple executors. We give CPU and memory resources to the driver using the following configurations. We will come back to this and discuss how to determine these values. But before that, let's talk about the executors. We use the following configuration to define our executor capacity. We keep these configuration values in mind before we start our application in production. There are many other Spark configurations. But those are subject to tuning depending upon the runtime behavior of your application. However, these are the core configurations to define your application resources. Running your application in the cluster without having a reasonable estimate of these values is like driving in the dark without a headlight. The point is straight. These values are super important even before you start your application for the first time in a production environment.

<img src="pics/79-resourse-planning-1.png" width="1000" />
<br>
<br>

Let's try to estimate these for our SBDL project. I will first talk about the driver. Here is the list of configurations for the driver. Allocating and determining resources for the driver container is straightforward. We already know the driver doesn't do any data processing. So the driver might not require a lot of CPU and memory. But your driver will do the following critical things.

- Create a Python worker process for PySpark
- Create a JVM process for running the Spark driver process.
- Py4J tunnel for communicating between Python and JVM

<img src="pics/79-resourse-planning-2.png" width="800" />
<br>
<br>

So the driver needs two types of memories. 

- JVM Heap memory 
- Off-Heap Overhead Memory

<img src="pics/79-resourse-planning-3.png" width="800" />
<br>
<br>

The JVM Heap memory is used by the JVM driver and Py4J tunnel. The Off-Heap non-JVM memory is used by the PySpark worker and Py4J tunnel. 

Let's talk about the JVM Heap memory. The JVM Heap memory is used for the following:

- Create an execution plan and data partitioning strategy, trigger jobs, allocate partitions and code to tasks, and monitor the progress 
- Collect and distribute any broadcast data 
- Collect data at the driver caused by collect() or take() actions 
 
The first one is CPU-intensive work. Most of the time, we do not implement multithreading in our Spark applications. But you have already learned to implement multithreading in Spark and run parallel Spark Jobs. If you are running multithreading, you need multiple cores. The best practice is to give one core per thread. But if you do not have multithreading, you can live with one CPU core for your driver. However, to be safer and not stress the driver with a single core, we recommend 2 CPU cores for production applications. We are anyway running Python and JVM processes. So, to be safer, let's assume we will use 2 CPU cores for the driver.

<img src="pics/79-resourse-planning-4.png" width="800" />
<br>
<br>


Now comes the memory. The broadcast and collect() actions are memory intensive. So you need some extra memory for broadcasting data and collecting data. We also have a general standard to give at least 2GB for each CPU core. So you should go with 4 GB for the driver because we are giving 2 CPU cores to the driver.

The point is straight. We do not want to try saving a lot on the driver. It is almost standard to go with 2 CPU cores and 4 GB for the driver. But remember, you will get approximately 50% of the JVM memory for data-related work. So if you have 4 GB to the driver, you can safely assume you have 2GB for broadcast and collecting data at the driver. Which should be good enough. 

<img src="pics/79-resourse-planning-5.png" width="800" />
<br>
<br>

You also need off-heap Overhead Memory for running PySpark in a Python worker The Overhead meory comes from the spark.driver.memoryOverhead. Spark uses the following formula to allocate overhead memory. So for our example, it will be 400 MB. And that should be enough. We do not increase it. 

<img src="pics/79-resourse-planning-6.png" width="800" />
<br>
<br>

But if you get Memory Overhead Exceeded exception at your driver, you must increase the overhead memory. Why does this happen? This can happen if you collect a lot of data from the driver and bring it to Python. Unfortunately, you gave 4GB of memory to your JVM. But you have only 400 MB at the Python worker. So you cannot even collect 400 MB of data at your PySpark driver. If you do, the Python worker starts expanding memory, and you will see Memory Overhead Exceeded. So make sure you do not collect too much data at the driver. If you want to, you must increase overhead memory. But in almost every other case, default memory overhead should be acceptable for the driver. And that's all for the driver cores and memory.

Let me quickly show you my decisions and summarize them. I am giving 2 CPU cores to my driver. I am not using multithreading in my driver, so 2 CPU cores are enough. I am giving 4 GB JVM heap memory. And that is ideal as 2GB per CPU core. But I am using PySpark. So I know JVM memory is not used by the PySpark worker. If I am collecting data at the driver, it will also come to the Python worker. So I increased my overhead memory to 1G. With this setting, I can safely collect approximately 600MB of data from the driver. The SBDL project is not collecting data from the driver. But I still prefer this configuration, so I have some extra space for my PySpark worker. And that's all for the driver resources.

<img src="pics/79-resourse-planning-7.png" width="800" />
<br>
<br>

Now let's talk about the executors. Here is the list of configurations for the executor. 

<img src="pics/79-resourse-planning-8.png" width="800" />
<br>
<br>

The first one is the spark.executor.cores. How many cores do you want to give to the executor? Is there any magic number? Yes. It is 5 for a Hadoop YARN cluster. Various experiments have found that 5 cores per executor work best for a Hadoop YARN cluster. So will go with 5 executor cores. An executor also needs some JVM heap memory and extra off-heap overhead memory like the driver. 

Let's talk about the JVM memory. I got 5 cores on my executor. So as a thumb rule, I should take 2GB per CPU core and allocate 10 GB for the executor. 

<img src="pics/79-resourse-planning-9.png" width="800" />
<br>
<br>

But you should also understand how Spark will use this 10 GB. Spark will take out 300MB for running the executor process itself. 

<img src="pics/79-resourse-planning-10.png" width="600" />
<br>
<br>

That's called reserved memory, which is fixed at 300MB per executor. Then you will give only 60% of the remaining for the executors. So you have only 5820 MB for the 5 cores to do data processing work. But 50% of this memory can be taken up by data caching. So you are left with 2910 MB for 5 CPU cores. So end of the day, you will have 582 MB per core. That's all you have. 

<img src="pics/79-resourse-planning-11.png" width="600" />
<br>
<br>

Each core will process one data partition. Is it enough to process one partition using 582 MB? It depends on your partition size. It usually takes around 4X memory to process X amount of data. Why 4x? Many reasons. Data in memory is always larger than the data on disk. It's not only data that takes up space. Spark also creates many in-memory structures during processing. You may also need some extra memory for sorting. Spark does a lot of things in memory. So if your data partition is X, you should provision at least 4X memory. Bigger is better, but 4X is a good starting point. 

Let's assume my partition size is 128 MB. So 4X of 128 MB comes to 512MB. That fits in my 582 MB per core. So I think I can live with 10 GB executor memory if I ensure all my partitions are below 128 MB. 

<img src="pics/79-resourse-planning-12.png" width="600" />
<br>
<br>

But ensuring your partition size is really hard. You never know. An aggregation or a Join may result in a larger partition size. We will talk about it later. But for now, 10 GB for 5 cores is a good starting point, and we will try to make sure our partitions don't go above 128 MB. So we are done with the JVM memory allocation. 

But Spark's executor also needs off-heap overhead memory. The formula for executor overhead memory is the same as the driver. Here is the formula.

<img src="pics/79-resourse-planning-13.png" width="600" />
<br>
<br>

For our example, it comes to 1 GB overhead memory. This number increases with the amount of executor memory. I have 10 GB of executor memory, so I get 10% of that. One GB of overhead memory looks enough for my project. The overhead memory is mainly used by container processes, network buffers, Python workers, and Py4J. I am not using any Python UDF, Python Packages, etc. So I know I am not going to have a Python worker. Overhead memory is critical for Python workers. But my application is free from Python workers. So I do not care much about the overhead memory. I will wait to see Memory Overhead Exceeded error before increasing my overhead memory. 

So we decided on our executor size. Let me summarize it. 

<img src="pics/79-resourse-planning-14.png" width="600" />
<br>
<br>

We decided to go with 5 cores per executor. I haven't applied any logic to making that decision. It is a magic number for Hadoop YARN clusters. Five CPU cores per executor perform best on Hadoop YARN. I am going to take 10GB of memory per executor. This number will give me approximately 580 MB for data processing. I will try to make sure all my partitions are below 128 MB. So I do not face memory problems. We still have some extra memory for caching. My application is not caching anything. So the extra memory for caching will be utilized for data processing as and when needed. And that gives me enough protection against some larger partitions.I do not use any Python package in my project, and no Python UDF is used. So I do not care much about the overhead memory and go with the default 10%.

So we decided on our executor capacity. Now the last question remains. How many executors do I need? That depends on my data volume and number of partitions. Why? Think about it. I have only five slots in one executor. How many executors do you need to process 10 partitions in parallel? 

<img src="pics/79-resourse-planning-15.png" width="600" />
<br>
<br>

You will need two executors. Two executors will give you 10 slots and allow you to process 10 partitions in parallel. So the number of executors depends on my partition count. But it is not that easy to know the partition count. I have to run my application and collect some data. But what do we want to know? We want to know two things. 
- Execution plan of my application
- Partition count for each stage in my execution plan. 

How do you get it? The easiest method is to run your application in a QA environment and capture these details. I have done that. I mean, I executed my application in the QA environment, went to the Spark UI, and captured the execution plan. Here it is. 

<img src="pics/79-resourse-planning-16.png" width="1200" />
<br>
<br>

I have only one action in my application. What is that? Send data to Kafka topic. And the action is being executed using the execution plan shown here. So I have five stages for my application. Let me name the stages, so we understand what is happening at each stage. 
- Stage 1 is reading the accounts table. 
- Stage 2 is to read parties
- Stage 3 is to read addresses. 
- Stage 4 is joining the party and address. 
- Stage 5 will join the party address with accounts. 

Everything else is a narrow transformation. So we do not worry too much about the internals of the stages. But we care about the stages and try to understand the data volume for each stage. Let me start putting some data volume numbers. 

<img src="pics/79-resourse-planning-17.png" width="1200" />
<br>
<br>

My accounts table is 100 GB, so stage one will read 100GB of data, and the same hundred GB will go to the exchange at the end of stage one. Similarly, parties table is 50GB, and the party address is 60GB. Stage 4 will join the party and address it, handling 110GB of data. We have 50GB parties and 60GB addresses, and it sums up to 110GB. The last stage will combine everything together so that one can handle 210GB of data.

Now let's start putting up partition count. Here it is.

<img src="pics/79-resourse-planning-18.png" width="1200" />
<br>
<br>

Calculating partition count is super simple for the first three stages. We know Spark default configurations will try to create 128 MB partitions. We can tune it but let's assume I am using the defaults. I am assuming 125 MB instead of a 128 MB partition for the simplified calculation. So the accounts table is expected to have 800 initial partitions. How? We have 100GB of data, and Spark, by default, will try to create 125 MB of even-sized partitions for my dataframe. I already covered the logic and formula for initial partitions in the earlier lectures. So you know this step is simple. Spark will automatically split the 100GB dataframe into 800 partitions. Similarly, the party dataframe should have 400 partitions, and the address should be read into 480 partitions. So far, so good. 

Now we must decide on the shuffle partitions. The default value of the shuffle partitions is 200. So If I use the default, the first stage will result in 200 partitions of 500MB each. That's bad. I planned to keep my partitions as small as 128 MB. I have only 582MB of memory for data processing at my executor. Generating 500MB partitions will either slow down my application or throw an OOM exception. We do not want to have 500 MB partitions. So let me increase the shuffle partitions to 800. Why 800? Because I want to preserve the initial partition size. I got 800 partitions in the beginning. Each partition is 125 MB, which is a good size for my application. So let's keep the shuffle partition to 800, so I can have the same 125 MB partitions at the end of stage 1. So we fixed the shuffle partitions to 800. But the shuffle partition count will impact all the stages. You cannot change the shuffle partition for each stage. You will set it once, and the same value is used for all the stages. The point is straight. The shuffle partition count will impact all the stages. 

Let's see how it impacts other stages. Stage two will also create 800 shuffle partitions. But the data is small for stage two. So each partition will be 62.5 MB. And that's fine for us. We do not want larger partitions. But smaller is fine. Similarly, stage three will have 75 MB partitions. But in the end, stages 1, 2, and 3 will have 800 partitions each. And all the partitions are either 125 MB or smaller. And that's fine for us. Now comes stage 4. Stage 4 combines parties and addresses and deals with 110GB of data. But the partition count is still 800. So the partition size will increase. Stage 4 will process and create 137.5 MB data partitions. That's a little bigger than 125MB, but it is still good. We are not going too big on partitions in stage 4. I think we are okay with the stage four size partition sizes. Now let's go to stage 5. This one deals with 210 GB of data. The partition count remains the same at 800.

<img src="pics/79-resourse-planning-19.png" width="1200" />
<br>
<br>

But the partition size will grow above 250MB. So the last stage could be a problem for us. How do we deal with it? I have two approaches. The first approach is to increase the shuffle partitions. Let's assume I make 1600 shuffle partitions. What will happen? All the partition sizes will become half. 

<img src="pics/79-resourse-planning-20.png" width="1200" />
<br>
<br>

Now the partition size of my last stage came down to 131.5 MB. And that comes within my range. But let's go back to the 800 shuffle partitions. Here it is.

<img src="pics/79-resourse-planning-21.png" width="1200" />
<br>
<br>

I have a little problem in my last stage. My partition size is coming around 250 MB. Is that a breaking condition for me? I think no. Why? I configured my Spark memory to get 500 MB for each core. I also have 500 MB for data caching. I am not caching anything. So the actual capacity is 1GB per core. We want 4X memory, and If I consider 1GB per core, I have 4X. So my stage five is also doable. The point is straight. I can increase the shuffle partitions to 1600 and reduce the partition size. Alternatively, I can increase the memory So I can handle larger partitions at stage 5. I am choosing the second option. Give higher memory to each executor. I already configured my executor memory to expand up to 1 GB. And I think it should work. So I will go with the 800 shuffle partitions.

Now I know my volumes and partition counts. And I also validated my executor configuration. Here it is.

<img src="pics/79-resourse-planning-22.png" width="1200" />
<br>
<br>

This configuration gives me up to 1GB per core for data processing. My maximum partition size is coming up to 250 MB. I have 4X memory for data processing. And that looks good to me. So we are now ready to translate this information into a number of executors. How many executors do I need for the best results? Let's see how we do that. Let's look at the stages.

Stages 1, 2, and 3 are independent. Spark could run all three stages in parallel. But we need CPU cores. How many cores do we need? It must be equal to the number of partitions. How many partitions do we have? We have 800+400+480 = 1680 partitions. If you have 1680 cores, you can run the first three stages in parallel. When you reach stage 4, you will require only 800 cores because you have only 800 partitions. Stage 5 cannot start until you finish stage 4. And stage five can also run 800 parallel tasks. 

The point is straight. You can run 1680 parallel tasks in the beginning. But later, you cannot run more than 800 parallel tasks. I am restricted to 800 parallel tasks for more than half of the execution plan. So taking more than 800 cores does not give me much value. I think I can go for 800 cores. My executor comes with 5 CPU cores. So I can try for 160 executors. That's a lot of resources. The best is to get 160 executors and achieve maximum parallelism. But If you cannot get 160, you can go for 80 executors or 40 executors. If I go for 40 executors, I can finish 160 executor work in four batches. You can even do it on 20 executors. It might take a little longer for your application to finish everything. But you can do it without any other problem. 

That's how we plan our resources. But in real-life projects, we do not go with all these paperwork and calculations at once. We run our application in a QA environment for the first time with some assumptions. Then we collect data about the table sizes, partitions, and stages and try working on the optimal resource plan. We again run it with the configurations and see the results. Go on tuning it further. So it takes 3 - 4 runs in the QA environment to arrive at configurations that can give you predictable results in the production environment. And that's what we want.

Let me summarize the final numbers for the SBDL project. So this is what I defined. 

<img src="pics/79-resourse-planning-23.png" width="400" />
<br>
<br>

The first three configurations are for the driver. The following five configurations are for the executor. The driver configurations must go in your Spark submit command. So let me open my project and update my spark-submit shell script. 

Section 13 Capstone Project\SBDL\sbdl_submit.sh

```sh
spark-submit --master yarn --deploy-mode cluster \
--py-files sdbl_lib.zip \
--files conf/sdbl.conf,conf/spark.conf,log4j.properties \
--driver-cores 2 \
--driver-memory 3G \
--conf spark.driver.memoryOverhead=1G
sbdl_main.py qa 2022-08-03
```

The spark.driver.cores configuration is given as --driver-cores. The spark.driver.memory is given as --driver-memory. The spark.driver.memoryOverhead goes o the --conf option. And that is all. I have four executor configurations. And I can keep them in my spark.conf file. Let me place it in the spark.conf QA section. The same can go to the PROD section also. 

That's all about estimating and configuring resources for your Spark application.



[⬆ Back to content](#content)




