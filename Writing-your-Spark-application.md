_Now that you have your project setup and ready, we will tackle the main topic of this wiki : Understanding this Framework, and how to use it._

The reason I made this Framework was to minimize development time and allow data engineer to focus on the key functionality of their project : **the transformation logic**

Here's a representation of a data processing ecosystem, and the position your project will take in it:

<img src="images/Screenshot_16.png" width="500">

###Defining our use case

Before we start, let's define what kind of things we want our Spark application to do for it to be ready for production:

- We have 8 databases : 
    - db1
    - db1_dev
    - db1_test
    - db1_staging
    - db2
    - db2_dev
    - db2_test
    - db2_staging
   
    Respectively for production, development, testing and staging environment.
(for more details on deployment environments see [this](https://en.wikipedia.org/wiki/Deployment_environment) link)&nbsp;

    **Note** : We have 8 physical databases, but in reality, those represents **db1** and **db2** in different environment. Only the database itself will be mentioned in the future to prevent ambiguity.

- We have 2 tables : table_1 and table_2 respectively from db1 and db2 databases

- We want our job to get data from both tables, apply some transformations and/or aggregations on them, join them together 
with a specific key, and apply some more transformations/aggregations before returning the result.

- We want to have good test coverage over our transformation logic.


###Writing the code

Now, let's start with our first class : our application class.

```
object SampleApplication extends SparkApplication {

  override val configDefinition: ConfigDefinition = ???

  override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = ???

  override def load(dataFrame: DataFrame,
                    database: String,
                    table: String,
                    optionalJobParameters: OptionalJobParameters[Nothing, Nothing]): Unit = ???
}
```

There are three components to define in order to have a fully functional application : 
- The **configDefinition** object that contains all the parameters for your processing job
- An **execution plan** that will define all the transformation logic of your job
- A **load** method that will define what will happen to the resulting dataFrame obtained after the processing is done

Here's a sketch of the different components in detail of our application :

<img src="images/Application.png" width="800">

Once you've defined all those components, your application will be ready to go and be submitted.

Now let's take each of these components and define them one by one.

The first component is the **ConfigDefinition** value

```
override val configDefinition: ConfigDefinition = ???
```

That component will load all the configuration and parameters, such as your job parameters, input data location, etc..

Let's create a ``SampleConfigDefinition`` class for this.

```
class SampleConfigDefinition extends ConfigDefinition{
  
  override val sourcesConf: Config = ???
  
  override val jobsConf: Config = ???
  
}
```

 - ``sourcesConf`` will be the conf file containing all the information about your input sources for the job
 - ``jobsConf`` will be the conf file containing the parameters of your job
 
For this project, the sources and jobs configuration files will be respectively defined in **sources.conf** and **jobs_params.conf**

```
  override val sourcesConf: Config = ConfigFactory.load("sources")

  override val jobsConf: Config = ConfigFactory.load("jobs_params")
```

**Note**: These configuration files need to be places in the **resources** folder of your project.

&nbsp; 
 
####The source configuration file

The source configuration file will be something like this :

```
databases {
  database1 = {
    env {
      dev = "db1_dev"
      test = "db1_test"
      staging = "db1_staging"
      prod = "db1"
    }
  },
  database2 = {
    env {
      dev = "db2_dev"
      test = "db2_test"
      staging = "db2_staging"
      prod = "db2"
    }
  }
}
tables {
  source1 = {
    default-env = "prod"
    database-name = "database1"
    table = "table_1"
  }
  source2 = {
    default-env = "staging"
    database-name = "database2"
    table = "table_2"
  }
}
```

The list of databases will be under the **databases** tag and the list of tables will be under **tables**

A few important things to notice when filling up this configuration file :
- For databases :
    - Each database has an ``env`` parameter, which will contain all your deployment environments

    - You can add as many environments as you want, with any name you want. The environment name will be 
included in the parameters when submitting your job. For example with ``staging = "db1_staging"``, 
when submitting your job through command line, you will add ``--env staging`` to launch your job in the corresponding environment

- For tables :
    - ``default-env`` represents the environment the job will be launched with, if you don't include the parameter **--env** when
submitting your Spark application.
    - ``database-name`` points to the tag from the databases list above, not the actual database access name (for table_2, database-name is database2 and not db2)
    - The tables you will define will be each referenced in your job by their source name. (in this case **source1** and **source2**)
    
With this configuration file, you have defined two sources : ``source1`` and ``source2``


####The job parameters configuration file

The job configuration file will be something like this :

```
jobs {
  job1 = {
    output-metadata {
      test-id-column = "col1"
      date-column = "export_date"
    }
    sources = [
      {
        source-name = "source1"
        selected-columns = ["col2", "col1", "col3"]
        drop-duplicate = false
      },
      {
        source-name = "source2"
        selected-columns = ["co22", "col11", "col33"]
      }
    ]
  }
}
```

- You need to define a job name that will be used as a reference to a particular job (here ``job1`` in this example)
- ``test-id-column`` represents a column with **unique identifiers** on your **output data** for testing your application. 
When testing your application, if your test fails because of a particular row in your output data, this column will be used to tell you
exactly what row is wrong. (for more information, see the Test coverage page of this wiki.)

    **Note** : You can choose to not define any test-id-column by erasing that line, in which case the Framework will choose the row number as the indicator
    
- ``date-column`` is a column that will be added to your output data containing the date the job has been submitted. (useful for keeping history on your data computation)
- ``sources`` is a list of the input data of the corresponding job.
- ``source-name`` is the name of the source you defined previously in the source configuration file above.
- ``selected-columns`` is a list of column that will be selected upon extracting data from your source. 
It is recommended to put only the columns needed for the corresponding job for optimization purpose.
- ``drop-duplicate`` is an _optional parameter_, that will determine whether we should drop any duplicates (rows with the same values for ``selected-columns`` columns will be dropped ).

    **Note**: The default value for ``drop-duplicate`` is true

We now have defined a job called ``job1``, which will have as input sources ``source1`` and ``source2``

Now that we have defined our configuration files, as well as our ``ConfigurationDefinition`` class, we can define the first component of 
our application in SampleApplication.scala.

```
  override val configDefinition: ConfigDefinition = new SampleConfigDefinition
```

####Defining the execution plan

The second component of your application is the Execution plan

```
  override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = ???
```

The execution plan is the most important component of our project. It represents the **transformation** logic that will
be applied to the input data.

The function defined here is a ``Map[String, ExecutionParameters]`` with the **job name** as key and an ``ExecutionParameters`` object as value
containing our execution plan.

Let's define our ``ExecutionPlan`` with a class named ``SampleExecutionPlan``

As we have seen above, an ExecutionPlan is not that simple. It has a component named the ``ExecutionPipeline``, 
which itself has a component named the ``Transformers``, so let's define all those components simultaneously.

Here's how the different components build up the execution plan :


<img src="images/ExecutionPlan.png" width="800">

From that, we can see how the components relate to each other :
- the ``ExecutionPlan`` contains the main logic for our job. It represents a sequence of ``Pipeline``
chained together with join operation in between, starting from sources, which is where you get your input data from
- the ``Pipeline`` contains a sequence of ``Transformer`` chained together to form a sequence of transformations
- the ``Transformer`` represents the transformation itself. It contains a function that transforms a ``DataFrame`` to another 
``DataFrame``, and you guessed it, these are the usual **Spark dataframes**.

So to give you a general idea, that's how for a give job, your ``ExecutionPlan`` will be used :

<img src="images/JobView.png" width="500">

The ``ExecutionPlan`` takes in a list of ``DataFrame`` (one dataFrame for each source)

&nbsp;

_Let's now try to implement all these components into our application._

**SampleExecutionPlan.scala**
```
class SampleExecutionPlan(implicit spark: SparkSession) extends ExecutionPlan {

  override val executionPipelines: ExecutionPipelines = new SampleExecutionPipelines

  import executionPipelines._
  import executionPipelines.transformers._

  override def getExecutionPlan(getSource: String => EitherRP): EitherRP = ???
}
```

<hr>

**SampleExecutionPipelines.scala**
```
class SampleExecutionPipelines extends ExecutionPipelines {

  override val transformers: Transformers = new SampleTransformers

  import transformers._
}
```

<hr>

**SampleTransformers.scala**
```
class SampleTransformers extends Transformers {

}
```

Here, we have defined three different components : 
- The ``SampleExecutionPlan`` component that contains a function ``getExecutionPlan`` and have access
to a ``SampleExecutionPipelines`` object and a ``SampleTransformers`` object.

- The ``SampleExecutionPipelines`` component that will contain a ``SampleTransformers`` object and all the 
**transformation pipelines** of your application

- The ``SampleTransformers`` component that will contain all the **transformers** of your application

We can now fill in some missing parts in our application

in **SampleApplication.scala**
```
override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = Map(
    "job1" -> ExecutionParameters(
      new SampleExecutionPlan
    )
  )
```
**Note** : We have added an element to our ``executionPlans`` Map, using ``job1``
as key. It is the exact same job name we have specified and created in our job configuration file **job_params.conf**

in SampleExecutionPlan.scala
```
  override def getExecutionPlan(getSource: String => EitherRP): EitherRP = {
    
  }
```

You now have a functional execution plan. However, you currently have no transformation defined, and your
job's execution plan is empty (shown by the empty function above). 

The next step will be to fill in these components to match our needs.

