_Now that you have your project setup and ready, we will tackle the main topic of this wiki : Understanding this Framework, and how to use it._

The reason I made this Framework was to minimize development time and allow data engineers to focus on the key functionality of their project : **the transformation logic**

Here's a simple sketch of a data processing ecosystem example, and the position your project will take in it:

<img src="images/ecosystem.png" width="500">

## Defining our use case

Before we start, let's define what kind of things we want our Spark application to do for it to be ready for production:

- We will define 8 databases : 
    - db1
    - db1_dev
    - db1_test
    - db1_staging
    - db2
    - db2_dev
    - db2_test
    - db2_staging
   
    Respectively for **production**, **development**, **testing** and **staging** environment.
(for more details on deployment environments see [this](https://en.wikipedia.org/wiki/Deployment_environment) link)&nbsp;

    **Note** : We have 8 physical databases, but in reality, those represents **db1** and **db2** in different environment. Only the database itself will be mentioned in the future to prevent ambiguity.

- We have 2 tables : table_1 and table_2 respectively from db1 and db2 databases

- We want our job to get data from both tables, apply some transformations and/or aggregations on them, join them together 
with a specific key, and apply some more transformations/aggregations before returning the result.

- We want to have good test coverage over our transformation logic.


## Writing the code

Now, let's start with our first class : our application class.

```scala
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

Here's a sketch representing the execution plan in our application :

<img src="images/Application.png" width="800">

Once you've defined all those components, your application will be ready to go and be submitted.

Now let's take each of these components and define them one by one.

The first component is the **ConfigDefinition** value

```scala
override val configDefinition: ConfigDefinition = ???
```

That component will load all the configuration and parameters, such as your job parameters, input data location, etc..

Let's create a `SampleConfigDefinition` class for this.

```scala
class SampleConfigDefinition extends ConfigDefinition{
  
  override val sourcesConf: Config = ???
 
  override val jobsConf: Config = ???
  
}
```

 - `sourcesConf` will be the conf file containing all the information about your input sources for the job
 - `jobsConf` will be the conf file containing the parameters of your job
 
For this project, the sources and jobs configuration files will be respectively defined in `sources.conf` and `jobs_params.conf`

```scala
  override val sourcesConf: Config = ConfigFactory.load("sources")

  override val jobsConf: Config = ConfigFactory.load("jobs_params")
```

**Note**: These configuration files need to be places in the **resources** folder of your project.

&nbsp; 
 
### The source configuration file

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
    - Each database has an `env` parameter, which will contain all your deployment environments

    - You can add as many environments as you want, with any name you want. The environment name will be 
included in the parameters when submitting your job. For example with `staging = "db1_staging"`, 
when submitting your job through command line, you will add in `--env staging` to launch your job in the corresponding environment

- For tables :
    - `default-env` represents the environment the job will be launched with, if you don't include the parameter `--env` when
submitting your Spark application.
    - `database-name` points to the tag from the databases list above, not the actual database access name (for `table_2`, `database-name` is `database2` and not `db2`)
    - The tables you will define will be each referenced in your job by their source name. (in this case `source1` and `source2`)
    
With this configuration file, you have defined two sources : `source1` and `source2`

&nbsp; 

### The job parameters configuration file

The job configuration file will be something like this :

```
jobs {
  job1 = {
    output-metadata {
      test-id-column = "index_col"
      date-column = "export_date"
    }
    sources = [
      {
        source-name = "source1"
        selected-columns = ["col2", "col1", "col3"]
      },
      {
        source-name = "source2"
        selected-columns = ["co22", "col11", "col33"]
        drop-duplicate = false
      }
    ]
  }
}
```

- You need to define a job name that will be used as a reference to a particular job (here `job1` in this example)
- `test-id-column` represents a column with **unique identifiers** on your **output data** for testing your application. 
When testing your application, if your test fails because of a particular row in your output data, this column will be used to tell you
exactly what row is wrong. (for more information, see the [Test coverage](https://github.com/vbounyasit/DataFlow/wiki/Writing-Unit-and-Integration-tests) page of this wiki.)

    **Note** : You can choose to not define any `test-id-column` by erasing that line, in which case the Framework will choose the row number as the indicator
    
- `date-column` is a column that will be added to your output data containing the date the job has been submitted. (useful for keeping history on your data computation)
- `sources` is a list of the input data of the corresponding job.
- `source-name` is the name of the source you defined previously in the source configuration file above.
- `selected-columns` is a list of column that will be selected upon extracting data from your source. 
It is recommended to put only the columns needed for the corresponding job for optimization purpose.
- `drop-duplicate` is an _optional parameter_, that will determine whether we should drop any duplicates upon extraction (rows with the same values for `selected-columns` columns will be dropped ).

    **Note**: The default value for `drop-duplicate` is true

We now have defined a job called `job1`, which will have as input sources `source1` and `source2`

Now that we have defined our configuration files, as well as our `ConfigurationDefinition` class, we can define the first component of 
our application in **SampleApplication.scala**.

```scala
  override val configDefinition: ConfigDefinition = new SampleConfigDefinition
```

&nbsp; 

### Defining the execution plan

The second component of your application is the Execution plan

```scala
  override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = ???
```

The execution plan is the most important component of our project. It represents the **transformation** logic that will
be applied to the input data.

The function defined here is a `Map[String, ExecutionParameters]` with the **job name** as key and an `ExecutionParameters` object as value
containing our execution plan.

Let's define our `ExecutionPlan` with a class named `SampleExecutionPlan`

As we have seen above, an ExecutionPlan is not that simple. It has a component named the `ExecutionPipeline`, 
which itself has a component named the `Transformers`, so let's define all those components simultaneously.

Here's how the different components build up the execution plan :


<img src="images/ExecutionPlan.png" width="800">

From that, we can see how the components relate to each other :
- the `ExecutionPlan` contains the main logic for our job. It represents a sequence of `Pipeline`
chained together with **join operations** in between, starting from sources, which is where you get your input data from
- the `Pipeline` contains a sequence of `Transformer` chained together to form a sequence of transformations
- the `Transformer` represents the transformation itself. It contains a function that transforms a `DataFrame` to another 
`DataFrame`, and you guessed it, these are the usual **Spark dataframes**.

So to give you a general idea, that's how for a given job, your `ExecutionPlan` will be used :

<img src="images/JobView.png" width="500">

In short, to make it simple, the `ExecutionPlan` takes in a list of `DataFrame` (one dataFrame for each source) and produces an output `DataFrame`

&nbsp;

_Let's now try to implement all these components into our application._

**SampleExecutionPlan.scala**
```scala
class SampleExecutionPlan(implicit spark: SparkSession) extends ExecutionPlan {

  override val executionPipelines: SampleExecutionPipelines = new SampleExecutionPipelines

  import executionPipelines._
  import executionPipelines.transformers._

  override def getExecutionPlan(getSource: String => EitherRP): EitherRP = ???
}
```

<hr>

**SampleExecutionPipelines.scala**
```scala
class SampleExecutionPipelines extends ExecutionPipelines {

  override val transformers: SampleTransformers = new SampleTransformers

  import transformers._
}
```

<hr>

**SampleTransformers.scala**
```scala
class SampleTransformers extends Transformers {

}
```

Here, we have defined three different components : 
- The `SampleExecutionPlan` component that contains a function `getExecutionPlan` and have access
to a `SampleExecutionPipelines` object and a `SampleTransformers` object.

- The `SampleExecutionPipelines` component that will contain a `SampleTransformers` object and all the 
**transformation pipelines** of your application

- The `SampleTransformers` component that will contain all the **transformers** of your application

We can now fill in some missing parts in our application

**in SampleApplication.scala**
```scala
override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = Map(
    "job1" -> ExecutionParameters(
      new SampleExecutionPlan
    )
  )
```
**Note** : We have added an element to our `executionPlans` Map, using `job1`
as key. It is the exact same job name we have specified and created in our job configuration file `job_params.conf`

**in SampleExecutionPlan.scala**
```scala
  override def getExecutionPlan(getSource: String => EitherRP): EitherRP = {
    
  }
```

### Building the execution plan

You now have a functional execution plan. However, you currently have no transformation defined, and your
job's execution plan is empty. 

The next step will be to fill in these components to match our needs.

The needs for our application jave been defined at the beginning of this chapter (more info [here](#defining-our-use-case)) : 

_"We want our job to get data from both tables, apply some transformations and/or aggregations on them, join them together 
with a specific key, and apply some more transformations/aggregations before returning the result."_

Let's assume that `table_1` and `table_2` look like this :

`table_1` :

| index_col | col1 | col2 | col3  |             
|:---------:|:----:|:----:|:-----:|
|     1     |  25  |  40  | text1 |
|     2     |  35  |  46  | text2 |
|     3     |  75  |  45  | text2 |
|     4     |  157 |  78  | text2 |
|     5     |  457 |  10  | text2 |
|     6     |  120 |  11  | text3 |

<hr>

`table_2`:

| index_col | col11 | col22 | col33 | col44 |
|:---------:|:-----:|:-----:|:-----:|:-----:|
|     1     |  100  |  200  |  300  |  500  |
|     2     |  100  |  200  |  300  |  350  |
|     2     |   70  |   15  |   30  |   45  |
|     2     |   0   |  120  |  125  |  500  |
|     3     |   10  |   15  |   20  |  456  |
|     3     |   20  |  254  |   30  |  155  |
|     4     |   10  |   15  |   20  |  712  |
|     5     |   10  |   15  |   30  |  555  |
|     6     |   90  |   15  |   65  |  451  |


#### Defining the transformations

Let's give a little more assumptions on what we want our application to do :

- We want to extract all the columns of `table_1`.
- We want to extract from `table_1` only the data with `text2` value in `col3`.
- For `table_1`, We want to multiply values of `col1` by 5 and the values of 
`col2` by 2.
- We want to extract the columns `col22`, `col11`, `col33` from `table_2` and keep duplicates.
- For `table_2`, we want to multiply the values of `col33` by the corresponding value of `col11`
and `col22`.
- For `table_2` we want to sum all the values in `col33` and call it `sum_of_col33` by te key defined in `index_col`, only keeping those two
columns in the result.
- We want to perform **an inner join** with the resulting DataFrames obtained from `table_1` and `table_2` with `index_col` as join key.
- In the resulting DataFrame, we want to multiply the values of `sum_of_col33` with the corresponding `col1` value, and call the new column `result`
- In the resulting DataFrame, We want to only keep the rows with value of `result` greater than `2000000`

**We have defined a lot of things here. I suggest you come back to these as we create the different component to have a better understanding of the transformations.**

&nbsp;

To satisfy this requirement, we will start by creating our transformers, represented by case classes :

```scala
class SampleTransformers extends Transformers {
  import org.apache.spark.sql.functions._

  case class FilterOnTable1() extends Transformer {
    override def transform(dataFrame: DataFrame): DataFrame = dataFrame.where(col("col3") === "text2")
  }

  case class MultiplyByFactor(columnName: String, factor: Int) extends Transformer {
    override def transform(dataFrame: DataFrame): DataFrame = dataFrame.withColumn(columnName, col(columnName) * factor)
  }

  case class MultiplyByColumn(columnName: String, multiplyByColumn: String) extends Transformer {
    override def transform(dataFrame: DataFrame): DataFrame = dataFrame.withColumn(columnName, col(columnName) * col(multiplyByColumn))
  }

  case class SumByColumn(keyColumn: String, columnToSum: String) extends Transformer {
    override def transform(dataFrame: DataFrame): DataFrame = dataFrame.groupBy(keyColumn).agg(sum(columnToSum).as(s"sum_of_$columnToSum"))
  }

  case class KeepGreaterThan(columnName: String, thresholdValue: Int) extends Transformer {
    override def transform(dataFrame: DataFrame): DataFrame = dataFrame.where(col(columnName) >= thresholdValue)
  }
}
```

- `FilterOnTable1` will keep all the rows which values in `col3` is equal to `text2`.

- `MultiplyByFactor` takes in two parameters `columnName` and `factor` and for each row
replace the value of `columnName` with the value multiplied by `factor`.

- `MultiplyByColumn` takes in two parameters `columnName` and `multiplyByColumn` and for each row
replace the value of `columnName` with the value multiplied by the value of column `multiplyByColumn`.

- `SumByColumn` tales in two parameters `keyColumn` and `columnToSum` and sum all the values of 
`columnToSum` after grouping them by `keyColumn`, and put the result in a column named `s"sum_of_$columnToSum"`.

- `KeepGreaterThan` takes two parameters `columnName` and `thresholdValue` and will keep 
all the rows which value in `columnName` is greater than `thresholdValue`.

- `RenameColumn` takes two parameters `columnName` and `newColumnName` and will rename the column `columnName`
to `newColumnName```.

**Note**: Some things can be done in a better way (such as making a general Filter transformer, or putting more operations in a single transformer), 
but for better understanding, I have created multiple transformers.

We now have our transformers ready, but we still need to fill in our execution plan.

After setting up your transformers, we need to setup our transformation pipelines.

```scala
class SampleExecutionPipelines extends ExecutionPipelines {

  override val transformers: SampleTransformers = new SampleTransformers

  import transformers._

  val table1Pipeline1 = Pipeline(
    FilterOnTable1()
  )
  val table1Pipeline2 = Pipeline(
    MultiplyByFactor("col1", 5),
    MultiplyByFactor("col2", 2)
  )
  val table2Pipeline = Pipeline(
    MultiplyByColumn("col33", "col11"),
    MultiplyByColumn("col33", "col22")
  )
  val table2AggregationPipeline = Pipeline(
    SumByColumn("index_col", "col33")
  )
  val postJoinPipeline = Pipeline(
    MultiplyByColumn("sum_of_col33", "col1"),
    RenameColumn("sum_of_col33", "result"),
    KeepGreaterThan("result", 2000000)
  )
}
```

A pipeline is just a sequence of Transformer objects in a Pipeline object. To define one, you
simply have to declare a pipeline as a `val` that will be used by the execution plan.

Let's now define our last component of the transformation logic : the `ExecutionPlan`

**in SampleExecutionPlan.scala**
```scala
  import executionPipelines._
  import executionPipelines.transformers._
  
override def getExecutionPlan(getSource: String => EitherRP): EitherRP = {

}
```
**Note**: the two imports `import executionPipelines._` and `import executionPipelines.transformers._` allow us to 
call any pipeline or transformer directly by their variable names, or case class name without having to worry about
importing them. You can see similar imports in `SampleExecutionPipelines.scala`

Before we start, there are a few things we haven't covered in the requirements :
- We want to extract all the columns of `table_1`.
- We want to extract the columns `col22`, `col11`, `col33` from `table_2` and keep duplicates.

So we need to make sure that the parameters in `jobs_param.conf` are correctly set :

```
    sources = [
      {
        source-name = "source1"
        selected-columns = ["index_col", "col2", "col1", "col3"]
      },
      {
        source-name = "source2"
        selected-columns = ["index_col", "co22", "col11", "col33"]
        drop-duplicate = false
      }
    ]
```

We can now build our `ExecutionPlan` in accordance to our use case (more info [here](#defining-the-transformations)) :

```scala
import com.vbounyasit.bigdata.transform.TransformOps._

override def getExecutionPlan(getSource: String => EitherRP): EitherRP = {
    val source1Pipeline = getSource("source1") ==> table1Pipeline1 ==> table1Pipeline2
    val source2Pipeline = getSource("source2") ==> table2Pipeline ==> table2AggregationPipeline
    val result = ???
    result
}
```
There are quite a few things to note here :
- The `getSource` function returns a pipeline that starts from the source you specify. The sources are the 
compulsory entry point of any `ExecutionPlan`. The source you provide is the name of the source you have 
defined in `sources.conf` previously, which are respectively `source1` and `source2`.

- The `==>` operator allows you to chain multiple Pipeline objects or any type of transformation object one after another.
For example, `table1Pipeline1 ==> table1Pipeline2` represents one Pipeline that will **append** the transformations in `table1Pipeline2`
to the ones in `table1Pipeline1`. There are other operations we can perform in our `ExecutionPlan` which we will get more familiar with as we progress.

- It is **very important** to add `import com.vbounyasit.bigdata.transform.TransformOps._` in your imports, as it will provide you
with all the necessary operators you will need in your `ExecutionPlan`.

Note: You can check [this section](#In-Depth-explanation-of-the-execution-plan-creation) to see different approach that could make your `ExecutionPlan` building a lot faster and boilerplate-free.

We have implemented the first part of our `ExecutionPlan` : Source extraction and initial transformations.
However, according to our use case's needs, we still need to join these two pipelines, and perform a third transformation before obtaining our result.

#### Defining a Joiner

In order to join two pipelines, we need to define a `Joiner`. It's a class that will define all the needed information for a **join operation** (join keys, join type, etc..).

```scala
class SampleJoiner extends Joiner {
  override val keys: List[JoinKey] = List(
    CommonKey("index_col")
  )
  override val joinType: String = "inner"
}
```

To define a `Joiner`, there are two things you need to be familiar with. Here's a preview of the classes `Joiner` and 
`JoinKey` from the Framework: 

**Joiner.scala**
```scala
trait Joiner {
  val keys: List[JoinKey]

  val joinType: String = "left"

  val joinPredicate: Option[Column] = None

  val postJoinTransformer: Option[DataFrame => DataFrame] = None
}
```

**JoinKey.scala**
```scala
object JoinerKeys {
  sealed trait JoinKey

  case class CommonKey(key: String) extends JoinKey

  case class KeyProjection(leftKey: String, rightKey: String, resultKey: String) extends JoinKey
}
```

For `Joiner` :

- `keys` represent the list of keys involved in your join operation.

- `joinType` represent your join operation's type (`left` as default value).

- `joinPredicate` **(Optional)** is quite complex. When performing a join operation, you actually provide **predicates**. The 
join keys you define are actually seen as 'predicates'. While joining two DataFrames, to match two rows, Spark will check 
whether the key column's value in the first DataFrame is equal to the one in the second DataFrame. 
`joinPredicate` allows you to add in custom predicates, if joining by matching keys isn't enough. 

    For example, you could write 
    ```scala
    override val joinPredicate: Option[Column] = Some(
        col("sum_of_col33") >= 250
    )
    ```
    which would add an additional condition to your join operation.
    
    Note : Be aware that adding in a condition in `joinPredicate` does not yield the same results as 
    performing your usual join operation, and then applying a `dataFrame.where(col("sum_of_col33") >= 250)` filter with this same
    condition.
    
- `postJoinTransformer` **(Optional)** represents a `DataFrame => DataFrame` function that will be applied immediately after your 
join operation. Sometimes, you would want to apply some 'data cleaning' transformation, not explicitly required by your use case, 
and you would not want to make a transformer for it nor display it on your `ExecutionPlan`. This is the purpose of this function.

The only compulsory parameter to define in a join operation is `keys`.

For `JoinKey` :

- You have two different types of join key : `CommonKey` and `KeyProjection`, respectively created for two separate cases:
    - `CommonKey` will be used when the key on both joined dataFrames have the same name. In this example, we have 
    `index_col` on `table_1` and `table_2`, so a `CommonKey` will be used.
    - `KeyProjection` will be used when the key on both joined dataFrames have different names. You will have
    to provide the `leftKey`, `rightKey`, and `resultKey` (the name of the key column after the join operation) parameters.
    
Now that we have our `Joiner`, let's complete our `ExecutionPlan`:

**In SampleExecutionPlan.scala**
```scala
import com.vbounyasit.bigdata.transform.TransformOps._

override def getExecutionPlan(getSource: String => EitherRP): EitherRP = {
    val source1Pipeline = getSource("source1") ==> table1Pipeline1 ==> table1Pipeline2
    val source2Pipeline = getSource("source2") ==> table2Pipeline ==> table2AggregationPipeline
    
    val result = source1Pipeline.join(source2Pipeline, new SampleJoiner)
    result ==> postJoinPipeline
}
```

### Defining output data persistence strategy
The hardest part of the application is done. However, things are not quite over yet. Indeed, we have 
defined our `ExecutionPlan`, and our application class should look like this :

```scala
object SampleApplication extends SparkApplication {

  override val configDefinition: ConfigDefinition = new SampleConfigDefinition

  override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[_, _]] = Map(
    "job1" -> ExecutionParameters(
      new SampleExecutionPlan
    )
  )

  override def load(dataFrame: DataFrame,
                    database: String,
                    table: String,
                    optionalJobParameters: OptionalJobParameters[Nothing, Nothing]): Unit = ???
}
```

We still need to define the last bit of it : the `load` method. This method will be called after the output DataFrame
has been computed by the `ExecutionPlan`, and will perform any action you want on the output DataFrame.
It takes multiple parameters : 
- The `dataFrame` parameter is the output DataFrame obtained after transformation
- The `database` and `table` parameters are the name of the output database and table to persist the resulting DataFrame in.
(these are provided by the user while submitting the Spark application as command line arguments)
- The `optionalJobParameters` parameter represents custom parameters such as **custom arguments** or **custom configuration files**.
(You can leave its type to `OptionalJobParameters[Nothing, Nothing]`, as we will not be using custom parameters
in this example. However, this concept will be discussed later on [here](https://github.com/vbounyasit/DataFlow/wiki/Defining-job-parameters))

Basically, all you need to perform your post-processing action is these parameters as well as a `SparkSession`, and this can be obtained from 
the `dataFrame` parameter as `dataFrame.sparkSession`. We will define this method with a simple `show()` one, but you can 
override this method with anything you want.

```scala
override def load(dataFrame: DataFrame,
                  database: String,
                  table: String,
                  optionalJobParameters: OptionalJobParameters[Nothing, Nothing]): Unit = {
    dataFrame.show()
}
```

We are now done with our application, and can submit it to the cluster to process our data !

#### Submitting your application
Submitting our application has a few requirements. You need to fill in a few command line arguments to correctly
submit your job. These different parameters go as follow : 
- `--output-table` : The output table to write the result to. The argument format should be `<database>.<table>`
- `--env`: The environment where the sources will be taken from. The available environments are defined in the `sources.conf` configuration file. For our example, 
the available environments are `dev`, `test`, `staging`, `prod`.

So for our application, to submit our application with input sources extracted from our production environment and 
output source saved in `db1.job1_result`, we would launch this command : 


`spark-submit <your parameters> --output-table db1.job1_result --env prod` 


_With `<your parameters>` being the usual Spark parameters you would 
provide depending on your ecosystem (packaged jar file, etc)._

### In Depth explanation of the execution plan creation

You must have noticed that we have created transformers and pipelines to implement our 
`ExecutionPlan`. This is mainly designed for large jobs with a lot of complex logic. However, it becomes quite 
annoying if we want to write quick and simple jobs on the fly. 

This section's objective is to give you a quick **alternative** to create your `ExecutionPlan`

The main idea is that, instead of defining and chaining pipelines with the `==>` operator, you can just use the transformers, or even 
`DataFrame => DataFrame` functions.

The following examples are valid and will return the same thing : 

```scala
getSource("source1") ==> table1Pipeline1 ==> table1Pipeline2
```

<hr>

```scala
getSource("source1") ==> table1Pipeline1 ==> MultiplyByFactor("col1", 5) ==> MultiplyByFactor("col2", 2)
```

<hr>

```scala
val multFunc = (dataFrame: DataFrame) => dataFrame.withColumn("col2", col("col2") * 2)
  
getSource("source1") ==> table1Pipeline1 ==> MultiplyByFactor("col1", 5) ==> multFunc
```

You can chain any kind of transformations together as long as their type is either `Pipeline`, `Transformer` or 
`DataFrame => DataFrame` function.

&nbsp;

You should now be able to write your own Spark application based on this Framework efficiently.

However, you are still missing a significant piece to be able to send your application into production : **Test coverage** .

This will be discussed in the next chapter : [Writing Unit and Integration tests](https://github.com/vbounyasit/DataFlow/wiki/Writing-Unit-and-Integration-tests)