_While you are writing your Spark application, you may encounter some cases where you will need to run the same job, but in different 
situations (processing data collected at a certain date, doing some data cleaning before, etc). 
To achieve this, you will need to define different parameters that will be provided beforehand, and will be taken into account in your pipelines._

_This chapter will showcase how to define such parameters._

**Note**: You do not need to read this chapter to create a perfectly functional project based on DataFlow. If you don't feel the need to 
define custom parameters for your jobs, feel free to skip this page.


## Defining custom command line arguments

So far, the only parameters you have to provide **as command line arguments** while submitting your job are :

- `--output-table` : The output table to write the result to. The argument format should be `<database>.<table>`
- `--env`: The environment where the sources will be taken from. The available environments are defined in the `sources.conf` configuration file.

It comes with no surprise that you might want to have more than just those two parameters if you want to write flexible and adaptable processing jobs.

Well, defining that kind of parameters is pretty simple with DataFlow. 

Let's showcase this with an example. We would like to allow our application to process data collected in a **certain period**. In order to achieve this, we need
to define two new parameters that will represent the boundaries of this period :

- `--start-date` will represent the beginning boundary of the data collection, following the `yyyy-MM-dd` format.
- `--end-date` will represent the ending boundary of the data collection, following the `yyyy-MM-dd` format.

To define such parameters, you will need to be clear on three things : 
- The name of the parameters (`start-date` and `end-date`).
- Default values for those parameters, in case they are not provided (we will choose today's date as default value for both).
- A validation rule that will check whether the value provided is in accordance with our need (we want our parameters in the `yyyy-MM-dd` format).

With this in mind, it is fairly easy to define what we want. First, we need to create a class that will inherit `ArgumentsConfiguration` :

`SampleArgumentsConf.scala`
```scala
class SampleArgumentConf extends ArgumentsConfiguration[SampleArgs]{

  override val name: String = "Sample arguments"

  override val defaultArguments: SampleArgs = SampleArgs(DateUtils.today(datePattern.pattern), DateUtils.today(datePattern.pattern))

  override val argumentsConfiguration: Map[String, ArgumentDefinition[SampleArgs]] = Map(
    "start-date" -> ArgumentDefinition(
      description = "The start date to filter data by",
      argumentMapping = (param, arg) => arg.copy(startDate = param),
      paramValidation = Some(ParamValidation(param => DateUtils.isValidDate(param, datePattern.pattern), s"The provided argument must be in format ${datePattern.pattern}"))
    ),
    "end-date" -> ArgumentDefinition(
      description = "The end date to filter data by",
      argumentMapping = (param, arg) => arg.copy(endDate = param),
      paramValidation = Some(ParamValidation(param => DateUtils.isValidDate(param, datePattern.pattern), s"The provided argument must be in format ${datePattern.pattern}"))
    )
  )
}
```



Under construction...