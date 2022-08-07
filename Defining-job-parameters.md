_While you are writing your Spark application, you may encounter some cases where you will need to run the same job, in different 
situations (processing data collected at a certain date, doing some data cleaning before, etc). 
To achieve this, you will need to define different parameters that will be provided beforehand, and will be taken into account in your pipelines._

_This chapter will showcase how to define such parameters._

**Note**: You do not need to read this chapter to create a perfectly functional project based on this Framework. If you don't feel the need to 
define custom parameters for your jobs, feel free to skip this page.


## Defining custom command line arguments

So far, the only parameters you have to provide **as command line arguments** while submitting your job are :

- `--output-table` : The output table to write the result to. The argument format should be `<database>.<table>`
- `--env`: The environment where the sources will be taken from. The available environments are defined in the `sources.conf` configuration file.

It comes with no surprise that you might want to have more than just those two parameters if you want to write flexible and adaptable processing jobs.

Well, defining that kind of parameters is pretty simple with this Framework. 

Let's showcase this with an example. We would like to allow our application to process data collected in a **certain period**. In order to achieve this, we need
to define two new parameters that will represent the boundaries of this period :

- `--start-date` will represent the beginning boundary of the data collection, following the `yyyy-MM-dd` format.
- `--end-date` will represent the ending boundary of the data collection, following the `yyyy-MM-dd` format.

To define such parameters, you will need to be clear on three things : 
- The name of the parameters (`start-date` and `end-date`).
- Default values for those parameters, in case they are not provided (we will choose today's date as default value for both).
- A validation rule that will check whether the value provided is in accordance with our need (we want our parameters in the `yyyy-MM-dd` format).

With this in mind, it is fairly straightforward to define what we want. First, we need to create a case class that will represent our `Arguments` object : 

`SampleArgs.scala`
```scala
case class SampleArgs(startDate: String, endDate: String)
``` 

Then, we need to create a class that will inherit `ArgumentsConfiguration`, with as generic type our `SampleArgs` class:

`SampleArgumentsConf.scala`
```scala
class SampleArgumentConf extends ArgumentsConfiguration[SampleArgs]{

  override val name: String = "Sample arguments"

  override val defaultArguments: SampleArgs = SampleArgs(DateUtils.today("yyyy-MM-dd"), DateUtils.today("yyyy-MM-dd"))

  override val argumentsConfiguration: Map[String, ArgumentDefinition[SampleArgs]] = Map(
    "start-date" -> ArgumentDefinition(
      description = "The start date to filter data by",
      argumentMapping = (paramValue, arg) => arg.copy(startDate = paramValue),
      paramValidation = Some(ParamValidation(paramValue => DateUtils.isValidDate(paramValue, "yyyy-MM-dd"), "The provided argument must be in format 'yyyy-MM-dd'"))
    ),
    "end-date" -> ArgumentDefinition(
      description = "The end date to filter data by",
      argumentMapping = (paramValue, arg) => arg.copy(endDate = paramValue),
      paramValidation = Some(ParamValidation(paramValue => DateUtils.isValidDate(paramValue, "yyyy-MM-dd"), "The provided argument must be in format 'yyyy-MM-dd'"))
    )
  )
}
```


Let's take a look at this piece of code : 

- `extends ArgumentsConfiguration[SampleArgs]` will allow us to define the case class that will represent our parameters and inherit our class from `ArgumentsConfiguration`.
- `name` is the name of our set of parameters.
- `defaultArguments` will be an instance of `SampleArgs` that will contain a default value for **each** of our parameters. In the 
event that any of them isn't provided, those values will be used. `DateUtils.today("yyyy-MM-dd")` is an utility function from the `DateUtils` 
class in this Framework that will retrieve, according to a pattern, the current date.
- `argumentsConfiguration` is where everything is defined.

`argumentsConfiguration` is a `Map[String, ArgumentDefinition[SampleArgs]]`, where each element will be in this form : 

```scala
    (parameter name) -> ArgumentDefinition(
      description = (parameter description),
      argumentMapping = (mapping function),
      paramValidation = (validation rule)
    ),
```

- `parameter name` is the keyword used as command line argument to define our parameter.
- `description` is a short description of the parameter's purpose.
- `argumentMapping` is a little more complicated : it's a `(String, SampleArgs) => SampleArgs` function, with as inputs the value of our parameter as `String`, and a `SampleArgs`(`arg`) object, and return the resulting `SampleArgs` object containing our parameter value (`paramValue`).

    In our example, `(paramValue, arg) => arg.copy(startDate = paramValue)` will simply take our `SampleArgs` object and set its `startDate` attribute to our 
    parameter value `paramValue`.
    
    **_Good to know_**: `copy` function available for any case class, and will set any attribute inside that case class to whatever value we want. To ensure immutability in 
    this operation, as a functional language, Scala must create a new "copy" of our case class with its attributes updated, hence its name.

- `paramValidation` represents the validation rule the parameter value will have to abide by in order to be accepted.
   - It's an attribute of type `Option[ParamValidation]`
   - `ParamValidation`'s prototype is 
       ```scala
       case class ParamValidation(validate: String => Boolean, failureMessage: String)
       ```
       `validate` is a function that takes in 
       our parameter value, and return a boolean representing the validation rule. 
       
       `failureMessage` is the message sent if the parameter value is invalid.
       
   With this in mind, we fill this attribute with 
   ```scala
   Some(ParamValidation(paramValue => DateUtils.isValidDate(paramValue, "yyyy-MM-dd"), "The provided argument must be in format 'yyyy-MM-dd'"))
   ```
   where `DateUtils.isValidDate` is a function that checks whether a value follows a certain format.
   
   **Note**: The `paramValidation` attribute is completely optional. If not provided, no validation rule will be applied and the parameter will be 
   accepted regardless of its value.

Defining this `ArgumentsConfiguration` class is the hardest part of the work. What we need to do now is integrate our `SampleArgs` object into our `ExecutionPlan` in order to 
make our processing pipeline use those parameters. This will be discussed in the final paragraph of this section.

## Defining custom parameters in a configuration file    

You can rest assured, as this section is a lot simpler than the previous one.

Aside from defining command line arguments that will be provided on the fly, you might also want to define some parameters in a configuration file (`.conf`) 
that could regroup for example some configuration constant values that you are unlikely to change many times in the future, or for some other reasons.

With this Framework, you can do that by :
- Create a case class that will represent the configuration parameters extracted from our file, `SampleAppConf.scala`:

    ```scala
    case class SampleAppConf(param1: Int, param2: String)
    ``` 
- Create a configuration file that will contain our parameters,
    `sample_parameters.conf`:
    ``` 
    param1: 0
    param2: "test"
    ```
- Override the `applicationConf` value in `SampleConfigDefinition.scala` :
    ```scala
    import pureconfig.generic.auto._
    
      override val applicationConf: ApplicationConf[SampleAppConf] = Some(
        ApplicationConfData("sample_parameters", pureconfig.loadConfig[SampleAppConf])
      )
    ```
    The `applicationConf` value is an `Option[ApplicationConfData[SampleAppConf]]` (`ApplicationConf` is just a type alias). 
    `ApplicationConfData`'s prototype is defined as 
    ```scala
    case class ApplicationConfData[T](configFileName: String, pureconfigLoaded: PureConfigLoaded[T])
    ```
    - `configFileName` is the name of the file the parameters will be saved in.
    - `pureconfigLoaded` is, to make it simple, the resulting entity from `PureConfig` library loading. All you have to do here is call the 
    `loadConfig` function from it and provide it with your config case class `SampleAppConf`.
    
After doing this, you should be all set with your custom configuration parameters. The only thing remaining is being able to use those parameters in our
`ExecutionPlan`, which will be discussed in the next paragraph.

## Putting all the pieces together

If you have defined either **custom command line arguments**, or **config file** loaded parameters, or both, you will have to integrate them into your 
processing pipelines, or `ExecutionPlan`. 

In order to do that, you will have to change a few things :

`SampleExecutionPlan.scala`
```scala
class SampleExecutionPlan(optionalParameters: OptionalJobParameters[SampleAppConf, SampleArgs])(implicit spark: SparkSession) extends ExecutionPlan
```

We added an attribute `optionalParameters` to `SampleExecutionPlan` which prototype is defined as :

```scala
case class OptionalJobParameters[Config, Argument](applicationConfig: Option[Config],
                                                     arguments: Option[Argument])
```

This attribute will available in your execution plan, where you will be able to use it as you see fit. It contains two optional parameters, `Option[SampleAppConf]` and `Option[SampleArgs]`.
Whichever you have defined will be available, and whichever you haven't, will return `None`.

After changing `SampleExecutionPlan` constructor, you will have to also change the content of your `executionPlans` 
function in `SampleApplication.scala` : 

```scala
  override def executionPlans(implicit spark: SparkSession): Map[String, ExecutionParameters[SampleAppConf, SampleArgs]] = Map(
    "job1" -> ExecutionParameters[SampleAppConf, SampleArgs](
      params => new SampleExecutionPlan(params),
      Some(new SampleArgumentConf)
    )
  )
```

Previously, our Map's element looked like this :
```scala
    "job1" -> ExecutionParameters(
      new SampleExecutionPlan()
    )
```
And now, it looks like this : 
```scala
    "job1" -> ExecutionParameters[SampleAppConf, SampleArgs](
      params => new SampleExecutionPlan(params),
      Some(new SampleArgumentConf)
    )
```

What changed here, is that instead of simply providing our `ExecutionPlan`, we provide an
`OptionalJobParameters[SampleAppConf, SampleArgs] => ExecutionPlan` function, where the input of it will just 
be given to our `SampleExecutionPlan` constructor. Moreover, we need to provide a second parameter,
 an `Option[ArgumentsConfiguration[SampleArgs]]`. That will be a new instance of the `SampleArgumentConf` we created
 previously: `Some(new SampleArgumentConf)`.

After doing this, you should be all set !

This is all you need to know about defining custom parameters for your application. 

<hr>

This chapter concludes our wiki documentation on this Framework, and you should be ready to create efficient 
and great projects with this Framework. 

_If you want to see a concrete example, step by step of the creation of a project based on this Framework, you can 
head to my second repository, which will contain a project based on this Framework [here](https://github.com/vbounyasit/MyDataFramework-projects/wiki)._
