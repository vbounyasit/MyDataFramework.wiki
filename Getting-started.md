Welcome to the Rift-ETL wiki!

_This section will provide you with all the knowledge required to setup and efficiently write your ETL projects with test coverage.
After reading this documentation, you should be familiar with using this Framework, and be able to cover most of your use cases._

# Getting Started

## Creating the project

_This section can be skipped, as it goes into details on how to setup a Scala project through Intellij, which should already be basic knowledge for 
most Scala developers.
If this is your case, you can skip this part and move directly to [Importing the libraries](#importing-the-necessary-libraries)._

Let's start with setting up our project. I will use [IntellijIDEA](https://www.jetbrains.com/idea/) for this.

First, let's start with creating our project and importing the required libraries.

[[images/Screenshot_1.png]]

[[images/Screenshot_2.png]]

Next, you will need to specify your groupId and artifactId. You can specify anything you want really, but if you want more
details on how to choose a semantically correct groupId and artifactId, [this page](https://central.sonatype.org/pages/choosing-your-coordinates.html) might help.

[[images/Screenshot_3.png]]

Next, just choose your project save location and Finish.

<img src="images/Screenshot_4.png" width="500">

You now have a basic Java Maven project. We now need to add support for Scala.

<img src="images/Screenshot_5.png" width="400">

Right click on the root directory of your project and click "Add Framework Support..."

[[images/Screenshot_6.png]]

[[images/Screenshot_7.png]]

_If you don't see the Scala language support, refer to [this section](#downloading-scala-language-support) to download the required plugin_

I chose to download the support for Scala 2.11.12. You can select any version you want, as long as it is in the 2.11.X version range
 
[[images/Screenshot_8.png]]

[[images/Screenshot_9.png]]

[[images/Screenshot_10.png]]

Now, you need to rename the java folders to scala (as we will be essentially working in scala).

[[images/Screenshot_11.png]]

And add a resource folder for tests.

<img src="images/Screenshot_13.png" width="400">

[[images/Screenshot_14.png]]

You should now have a project ready. The next step will be importing the necessary libraries in your pom.xml file.

[[images/Screenshot_15.png]]


## Importing the necessary libraries

Now that you have your project setup and ready, the only thing left to do before we start is to import all the necessary libraries.

There are essentially only one library to import, as Spark and Scala libraries are already included in my Framework.

```
    <dependencies>
        <dependency>
            <groupId>io.github.vbounyasit</groupId>
            <artifactId>rift-etl</artifactId>
            <version>1.8.1-SNAPSHOT</version>
        </dependency>
    </dependencies>
```

However, you need to add a build library support for maven, for compiling scala projects.

```
    <build>
        <sourceDirectory>src/main/scala</sourceDirectory>
        <testSourceDirectory>src/test/scala</testSourceDirectory>
        <plugins>
            <!-- Scala compile config -->
            <plugin>
                <groupId>net.alchim31.maven</groupId>
                <artifactId>scala-maven-plugin</artifactId>
                <version>3.4.4</version>
                <executions>
                    <execution>
                        <goals>
                            <goal>compile</goal>
                            <goal>testCompile</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
```

Voila, you now have a Scala project ready, with all the necessary libraries to start making your own ETL project !

[Head to the next section of the wiki to get started with coding](https://github.com/vbounyasit/Rift-ETL/wiki/Writing-your-Spark-application)

&nbsp;

&nbsp;

## Downloading Scala language support

If you don't already have the Scala language support plugin downloaded in your IDE, you can download it from the IDE main interface.

<img src="images/Screenshot_16.png" width="500">

<img src="images/Screenshot_17.png" width="500">

Just press "Install" on the first suggestion for Scala language support, and restart your IDE after downloading it.

<img src="images/Screenshot_18.png" width="500">
