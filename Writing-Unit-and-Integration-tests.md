
_Writing tests for your application is an absolute must. Not only does it make sure that your code is doing what's 
expected, but it will allow other developers of your team to have a better understanding of it. It automates a very time consuming 
part of your workflow, and provides your team with a written proof that your code is working._

The second part of the Framework I have written includes a support for **Unit and Integration testing**.

Writing tests for Spark applications is quite different than writing tests for other types of application. You have to 
test each of your transformers (Unit testing) and test your full transformation logic (Integration testing). Both of those 
imply having test **input data** and **output data**.

From my experience, writing these kind of tests can get very repetitive, and as the transformation logic complexity increase,
the code complexity increases, and so does the time spent writing them. I had some projects where the time I spent writing 
tests for a job took way more time than writing the code itself. So I figured I could try and make a good support that could 
minimize that time.

Here's how the testing works : 
- For Unit testing, you create an `UnitTestDefinition`, where you define one or multiple test cases for a given `Transformer`, 
while providing an input and expected output `DataFrame`, and simply launch the `UnitTestGenerator` to test all your transformers.

- For Integration testing, you create `.json` files for each input sources for a given job, and fill them with your input data, 
and another `.json` file for your expected output data, and launch the `TestGenerator` to test your job and seek out potential anomalies.

**Note**: The following showcased classes will be created in the`test/scala` folder.


### Setting up Integration tests
There will be one integration test per for each job defined in `jobs_params.conf`. In order to set this up, you will need to create two
components : 

- The `ResourceUpdater` which will create template `json` files for your input data to fill in.

- The `TestGenerator` that will take in the input data defined in your `json` files, apply a given job transformation, and 
compare the output with your expected result.

#### The Resource updater

The `ResourceUpdater` has a pretty simple body : 

```scala
object SampleResourcesUpdater extends JsonResourcesUpdater {
  override val sparkApplication: SparkApplication[_, _] = SampleApplication

  def main(args: Array[String]): Unit = {
    run()
  }
}
```

- `sparkApplication` refers to the Application you want to test. You can have multiple Application objects in your project, and 
a set of tests for each of them.
- a `main` method that will simply run the `ResourceUpdater`

**Note**: The `SampleResourceUpdater` class extends `JsonResourcesUpdater`, which is an updater designed for `json` files. This is currently 
the only existing format at the moment, but I plan on adding new formats such as `csv`, or `txt` files in the future.

When you run your `ResourceUpdater`, it will :

- Create a folder with the name of your job, and an `in` folder inside, with your input data files in format `<databasse>.<table>.json`.
- Fill in a `source_history.txt` with a short summary of the actions performed (such as source creation, column update, etc). 

Whenever you change something in your job, like adding or removing columns extracted in your `jobs_params.conf` file, you don't need to delete your `json` files,
you simply have to run your `ResourceUpdater`, and it will update the right files for you.

After running our `ResourceUpdater`, the following files will be created in `resources/jobs/job1/in`:

`db1.table_1.json`:
```json
[{
  "index_col":"TO_FILL",
  "col2":"TO_FILL",
  "col1":"TO_FILL",
  "col3":"TO_FILL"
},{
  "index_col":"TO_FILL",
  "col2":"TO_FILL",
  "col1":"TO_FILL",
  "col3":"TO_FILL"
}]
```

`db2.table_2.json`:
```json
[{
  "index_col":"TO_FILL",
  "co22":"TO_FILL",
  "col11":"TO_FILL",
  "col33":"TO_FILL"
},{
  "index_col":"TO_FILL",
  "co22":"TO_FILL",
  "col11":"TO_FILL",
  "col33":"TO_FILL"
}]
```

The `source_history.txt` file will keep track of the last 5 runs : 

```
Sources Updates for [job1] source1 : Source created.
Sources Updates for [job1] source2 : Source created.
----------------------------------------------------------
```

Your input data files have been created. However, we can see that they have to be filled. Each column have been assigned 
the default `To_FILL` value, indicating that the `TestGenerator` will fail as long as one of the column has this value.

Here's a reminder of the content of our tables, which will serve as our input test data : 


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


We can now fill our files accordingly :

`db1.table_1.json`:
```json
[{
  "index_col": 1,
  "col2": 40,
  "col1": 25,
  "col3": "text1"
},{
  "index_col": 2,
  "col2": 46,
  "col1": 35,
  "col3": "text2"
},{
  "index_col": 3,
  "col2": 45,
  "col1": 75,
  "col3": "text2"
},{
  "index_col": 4,
  "col2": 78,
  "col1": 157,
  "col3": "text2"
},{
  "index_col": 5,
  "col2": 10,
  "col1": 457,
  "col3": "text2"
},{
  "index_col": 6,
  "col2": 11,
  "col1": 120,
  "col3": "text3"
}]
```

`db2.table_2.json`:
```json
[{
  "index_col": 1,
  "co22": 200,
  "col11": 100,
  "col33": 300
},{
  "index_col": 2,
  "co22": 200,
  "col11": 100,
  "col33": 300
},{
  "index_col": 2,
  "co22": 15,
  "col11": 70,
  "col33": 30
},{
  "index_col": 2,
  "co22": 120,
  "col11": 0,
  "col33": 125
},{
  "index_col": 3,
  "co22": 15,
  "col11": 10,
  "col33": 20
},{
  "index_col": 3,
  "co22": 254,
  "col11": 20,
  "col33": 30
},{
  "index_col": 4,
  "co22": 15,
  "col11": 10,
  "col33": 20
},{
  "index_col": 5,
  "co22": 15,
  "col11": 10,
  "col33": 30
},{
  "index_col": 6,
  "co22": 15,
  "col11": 90,
  "col33": 65
}]
```

**Note**: It's important to notice that the columns in our `json` files are not written in the same order as in our tables, but in the one 
defined in `jobs_params.conf`, in the `selected-columns` parameter. This is intended because I believe some use cases require you to 
deliver your output data with a very specific order in your columns.

#### Defining the expected output data and launching our tests

Now that the `ResourceUpdater` has been defined, let's create our `TestGenerator`:

```scala
class SampleTestGenerator extends JobsTestGenerator {

  override val sparkApplication: SparkApplication[_, _] = SampleApplication

  override val hiveEnvironment: HiveEnvironment = new HiveEnvironment(new JsonDfLoader)

  override val dataFrameWriter: DataFrameWriter = new JsonDfWriter

  executeTests()
}
```

The implementation is quite similar to the `ResourceUpdater`, with a few more stuff to define : 

- `sparkApplication` is the application you want to run your tests on.

- `hiveEnvironment` defines the type of Hive environment you want to run your tests in. When you run your `TestGenerator`,
a local test hive environment will be created, with databases and tables, queryable with the `spark.read.table()` function.
You have to provide a `JsonDfLoader` to allow the system to know which type of files it should read as input data (`json` here).

- `dataFrameWriter` represents the type of writer that will be used for writing your expected output data file (`json` here).

- `executeTests()` will simply run your integration tests.

So far, we only have our input data files generated by the `ResourceUpdater`. So you might be wondering how we will create 
our expected output data file. Well, the answer here is not very intuitive, but I figured that it would make things easier to do it that way.

- You need to run `SampleTestGenerator` once, which will fail your tests (since you haven't defined any expected output data to compare with),
but will create an output file template for you in `resources/jobs/job1/out`, that you will be able to fill.

- After filling in the right values, you just need to run `SampleTestGenerator` again to test your job(s).

After running `SampleTestGenerator` for the first time, the test will fail with the following error : 

`No output file could be read for this Job. Creating a file from the result obtained in this test.`

A new output file will be created in `resources/jobs/job1/out` :

`job_results.job1.json`:

```json
[{
  "index_col": 2,
  "col2": 92,
  "col1": 175,
  "col3": "text2",
  "result": 1055512500
},{
  "index_col": 4,
  "col2": 156,
  "col1": 785,
  "col3": "text2",
  "result": 2355000
},{
  "index_col": 5,
  "col2": 20,
  "col1": 2285,
  "col3": "text2",
  "result": 10282500
}]
```

**Note**: You can notice that the output file created is named `job_results.job1.json`. That is due to the fact that since 
we are not the ones providing the output database and table, default values have been chosen (`job_results` as database and `<job name>` as table).

<hr>

The file that has been created will contain the output data obtained after running the job on the input data files generated. 
**These values have to be checked and validated, as they won't necessarily be the ones you expect. They are just the ones obtained after 
running your job**.

If the values are correct, then your Integration test is done. However, if it is not what you expect, you will need to change these values 
accordingly and fix your `ExecutionPlan`, as it also means your job is not doing what you expect it to do.

I have made the Integration test expected output data file creation this way because it makes it easier to fill, 
as you will be able to spot the errors quickly, and will only have to fill in the values for those errors, and not 
the entire DataFrame yourself.

#### Handling failing tests

If your test succeeds, all good. However, what happens when it fails ? There are two possible situations : 

- Either it fails because of a schema error (such as columns not being found, duplicate columns, etc..) and the error stack trace 
will be displayed as a Spark error. I trust the user to be able to fix those error by himself/herself.

- Either it fails because of a data error. Which means that the output data obtained by running your job does not match the 
expected output data defined in `resources/jobs/<job name>/out`, in which case a very detailed log will be displayed, 
allowing you to fix your problem fairly quickly.

In the second case, if for example we replace the value of `col2` to `25` for `index_col = 5`, and the value 
of `col1` to `800` for `index_col = 4` in `job_results.job1.json`, our test will fail with the following stack trace : 

```
2019-06-13 04:57:46.794 INFO  [com.vbounyasit.bigdata.sample.SampleTestGenerator] - DataFrame comparison found some differences. showing results...
+---------+-----------+--------+--------+
|index_col|column_name|expected|obtained|
+---------+-----------+--------+--------+
|        4|       col1|     800|     785|
|        5|       col2|      25|      20|
+---------+-----------+--------+--------+


Resulting DataFrame was not equal to Expected DataFrame.
```

You can see here that the table showcased gives very detailed information on why your test failed.

### Setting up Unit tests

Aside from testing your jobs, you need to test your `Transformer` or `Pipeline` you have implemented. To do that, 
you will have to write **Unit tests**.

There are two components to define in order to have your Unit tests setup : 

- The `UnitTestDefinition` that will contain all the information for each of your unit test cases (such as transformers, input data, expected output data, etc.)
- the `UnitTestGenerator` that will launch tests on a given sequence of `UnitTestDefinition`

Let's create our `UnitTestDefinition` : 

```scala
class SampleUnitTestDefinition(implicit spark: SparkSession) extends UnitTestDefinition {

  override protected val executionPipelines: SampleExecutionPipelines = new SampleExecutionPipelines

  override val unitTests: Seq[UnitTest] = Seq(

  )
}
```

- `executionPipelines` represents the `ExecutionPipelines` you want to create your tests for. You will be able to 
- `unitTests` will be the actual list of unit tests you want to assert.

Here's a preview of the `UnitTest` case class :

```scala
case class UnitTest(name: String,
                      transformer: TransformationDef,
                      inputDf: DataFrameDef,
                      outputDf: DataFrameDef)
```

`UnitTest` represents a definition for a test on a given transformation. You can define `TransformationDef` with
any type of transformation such as `Pipeline`, `Transformer` or a `DataFrame => DataFrame`function.

Here's a test for `FilterOnTable1`:

```scala
override val unitTests: Seq[UnitTest] = Seq(
    UnitTest(
      "Filter table 1",
      FilterOnTable1(),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("col1", IntegerType),
          ("col3", StringType)
        ),
        Row(5, "text2"),
        Row(15, "text2"),
        Row(205, "text2"),
        Row(545, "text1"),
        Row(545, "text3")
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("col1", IntegerType),
          ("col3", StringType)
        ),
        Row(5, "text2"),
        Row(15, "text2"),
        Row(205, "text2")
      )
    )
  )
```

As you can see, the definition of a Unit test is quite intuitive. For the `TransformationDef`, you don't actually have to
create an object `TransformationDef`, but just provide any transformation you wish to test. As said above, it can be a `Pipeline`, `Transformer` or a `DataFrame => DataFrame`function.

Here's the rest of the `UnitTestDefinition` class :

```scala
override val unitTests: Seq[UnitTest] = Seq(
    UnitTest(
      "Filter table 1",
      FilterOnTable1(),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("col1", IntegerType),
          ("col3", StringType)
        ),
        Row(5, "text2"),
        Row(15, "text2"),
        Row(205, "text2"),
        Row(545, "text1"),
        Row(545, "text3")
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("col1", IntegerType),
          ("col3", StringType)
        ),
        Row(5, "text2"),
        Row(15, "text2"),
        Row(205, "text2")
      )
    ),
    UnitTest(
      "Multiply column by factor",
      MultiplyByFactor("testCol", 10),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(5, 6),
        Row(7, 8),
        Row(9, 10),
        Row(0, 20)
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(50, 6),
        Row(70, 8),
        Row(90, 10),
        Row(0, 20)
      )
    ),
    UnitTest(
      "Multiply column by column",
      MultiplyByColumn("testCol", "testCol2"),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(5, 6),
        Row(7, 8),
        Row(9, 10),
        Row(0, 20)
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(30, 6),
        Row(56, 8),
        Row(90, 10),
        Row(0, 20)
      )
    ),
    UnitTest(
      "Sum by column",
      SumByColumn("keyCol", "testCol"),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("keyCol", IntegerType),
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(1, 5, 6),
        Row(1, 7, 8),
        Row(2, 9, 10),
        Row(2, 8, 10),
        Row(3, 0, 20),
        Row(3, 9, 4),
        Row(3, 9, 2),
        Row(4, 6, 30),
        Row(5, 9, 20)
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("keyCol", IntegerType),
          ("sum_of_testCol", IntegerType)
        ),
        Row(1, 12),
        Row(2, 17),
        Row(3, 18),
        Row(4, 6),
        Row(5, 9)
      )
    ),
    UnitTest(
      "Keep column with value greater than val",
      KeepGreaterThan("testCol", 5),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(4, 1),
        Row(2, 8),
        Row(9, 10),
        Row(0, 20),
        Row(6, 21),
        Row(8, 25)
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(9, 10),
        Row(6, 21),
        Row(8, 25)
      )
    ),
    UnitTest(
      "Rename column",
      RenameColumn("testCol", "newCol"),
      inputDf = DataFrameDef(
        DataFrameSchema(
          ("testCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(4, 1),
        Row(2, 8),
        Row(9, 10)
      ),
      outputDf = DataFrameDef(
        DataFrameSchema(
          ("newCol", IntegerType),
          ("testCol2", IntegerType)
        ),
        Row(4, 1),
        Row(2, 8),
        Row(9, 10)
      )
    )
  )
```

As you can see, we have quite a lot of code here for 6 transformers. If you feel you'd prefer having 
smaller code separated in multiple classes, feel free to create multiple classes inheriting `UnitTestDefinition` and 
add them all in the `unitTestDefinitions` sequence defined in `SampleUnitTestGenerator`.

When one of your test fails, the console will show you both expected dataFrame and obtained dataFrame for you to compare and fix your test,
or your transformer. For example, if we replace the first expected row `Row(30, 6)` in `MultiplyByColumn` test by `Row(35, 6)`, we get : 

```
2019-06-14 19:50:56.808 INFO  [com.vbounyasit.bigdata.sample.SampleUnitTestGenerator] - Expected DataFrame
+-------+--------+
|testCol|testCol2|
+-------+--------+
|     35|       6|
|     56|       8|
|     90|      10|
|      0|      20|
+-------+--------+

2019-06-14 19:50:56.891 INFO  [com.vbounyasit.bigdata.sample.SampleUnitTestGenerator] - Resulting DataFrame
+-------+--------+
|testCol|testCol2|
+-------+--------+
|     30|       6|
|     56|       8|
|     90|      10|
|      0|      20|
+-------+--------+

Expected dataFrame was not equal to Obtained dataFrame
```

With all these components, you now have an application with good test coverage regarding your transformation ! 

**Note**: To run your Integration tests and Unit tests, simply run the `SampleTestGenerator` and `SampleUnitTestGenerator` classes.

#### Configuring the logging properties

Before we finish with this chapter, there's still something I recommend you doing : **configuring your logging format**. 
It will make your logging cleaner, add a time stamp for each logs and filter some annoying and unnecessary logs.

Create a `log4j.properties` in your `src/main/resources` folder : 

```
log4j.rootLogger=INFO, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.Target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{yyyy-MM-dd HH:mm:ss.SSS} %-5p [%c] - %m%n
# SPARK-9183: Settings to avoid annoying messages when looking up nonexistent UDFs in SparkSQL with Hive support
log4j.logger.org.apache.hadoop.hive.metastore.RetryingHMSHandler=FATAL
log4j.logger.org.apache.hadoop.hive.ql.exec.FunctionRegistry=ERROR
log4j.logger.com.vbounyasit=INFO
```

The [last chapter of this wiki](https://github.com/vbounyasit/DataFlow/wiki/Defining-custom-parameters-for-your-jobs) is about defining custom arguments or custom configuration files, in case you want to 
have more than the default command line arguments, or configuration files implemented, and would like to add your own parameters.
