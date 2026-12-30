Goal:
Create a plan to build an application to load large data sets into Neo4j in an effctive manner. 

Data inputs:

1. Node data files. 

There can be 1 or more files for each node label. 

The format of the files can be rows of json lines. 

Each row could look like

{nodeKey: nodeKey, label: label2, additionalLabels: [], properties: {}}

The node key is the primary key of the node. 

2. Relationship data files.

There can be 1 or mode files for each relationship type. 

The format of the files can be rows of json lines. 

Each row could look like

{startNode: nodeKey1, endNode: nodeKey3, type: relType1, properties: {}}

3. There could be a data model file. It can look like

{
    Nodes: [
        label1,
        label2
    ],
    Relationships: [
        {
            startLabel: label1
            endLabel: label2
            type: relType
        }
    ]
}

We might want to leverage this model to build optimal loading approach.

Requirements:

1. The input data needs a configuration file.

2. Load the nodes in parallel using CREATE. We do not want to use indexing. We might want leverage loading
the nodes in paralllel. We might want to start loading different labels in parallel first and once say few labels
are complete we might want to load the same label nodes also in parallel.

3. We want the number of load threads to be configurable. 

4. We want the load batch wsize to be configurable.

5. We want to persist the node key to neo4j node id into a persistence layer, might be a swlite or duckdb. Decide which layer could be optimal. 

6. We might want to track the batches that are failed and able to retry only that batch. Since we are using CREATE statements
we have to make sure we won't replay same batch more than once.

7. We need to leverage the node key to node id map and want to update the relationship data to update the node key to node id and generate separate files for data load purpose. 

8. The app should be able to leverage the data model to prepare the parallel data loading approach to reduce locking contention. 

For example say relType1 is between label1 and label2 and relType2 is between label3 and label4. There is no locking conflict 
between relType1 and relType2. We want to load these types in parallel. 

If there is a relType1 that has lot of data, we have to look the start node id and end node id and prepare a loadig approach to reduce locking. 

If you think this can be done by an agent in an effective manner than the app itself then prepare a agent building plan for this purpose.

Future Work:

All the requirements we have listed in the section above are for day 0 data load purpose. For day 1 data load we want to make sure these aspects could be addressed by the app.

1. Look up the nodes in the database and prepare the existing node key to node id mapping. 
2. Prepare the data load for missing nodes and add the node key to node it to persistence layer.
3. If a relationship type cardinality between 2 nodes is distinct then we need to do a lookup from the database and move that list to updating properties if there are any. We will do lookup only for those node id's that are old. If at least one of the nodes are the new nodes then we will make sure that is moved to the new relationship to be created list and we will not do a look up.
4. If the relationship type is always a new one to be added we want to add that to the list of new rels to be created.
5. There are few complex data models that might give us more hints on how we load the relationships rather than just
look at start and end nodes.

Data Models:

Here are few data models where we can look at loading the relationships more efficiently.
May be an approach to define the models also could be prepared based on this data.

Model 1 ::

Customer -[:HAS_SUMMARY]->(summary)-[:FOR_PRODUCT_GROUP]->(productGroup)

There is an unique summary node for Customer and Product Group combination. In this case we could one thread for 
each product group and load them in sequence. Same approach can be used for customers. 

Model 2 ::

Patient -[:FIRST_ENCOUNTER]->(encounter)

Patient -[:LAST_ENCOUNTER]->(encounter)

(encounter) -[:NEXT]-> (encounter2)

encounter -[:HAS_DIAGNOSIS]-> diagnosis

encounter -[:HAS_PRESCRIPTIN]-> drug

encounter -[:HAS_PROVIDER]-> provider

This model captures the patient journey. Patient is connect to First and Last encounters in the encounter chain for that patient.

The encounters are chained using NEXT relationship. All the context for that encounter is connected using appropriate 
relationships. 

Patient can be connected to intermediate encounter nodes between first and last based on need like YEARLY marker relationship that tells us that is the first encounter in that year. These marker relationships can help us navigate the encouter chain for a given year without using indexes.

Model 3 ::

Customer -[:FIRST]-> (Day)
Customer -[:LAST]-> (Day)
(Day) -[:NEXT]-> (Day)

(Day) -[:FIRST_EVENT]-> (event)
(Day) -[:LAST_EVENT]-> (event)
(event) -[:NEXT]-> (event)

(event) -[:HAS_CONTEXT]-> (context)

The customer is connected to set of days with relationships to first and last day of consequence. 
The days are connected using NEXT event. Days are consequential.
Each day has set of events connected as a chain with only first and last events connected to day.


Please provide suggestions how to handle these kinds of aspects. Would it make sense to build an agent to handle these data models and how to handle the data loading aspects. May be it is good to have an agent to learn the data models and their
complexities. Do provide a plan to build an agent to handle these aspects also.

