using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace BookOverflow.Tests;

/// <summary>Starts Kafka and the Schema Registry once for the test run, and stops them at the end.</summary>
[TestClass]
public static class TestRun
{
    public static KafkaFixture Kafka { get; } = new KafkaFixture();

    [AssemblyInitialize]
    public static Task StartAsync(TestContext context) => Kafka.InitializeAsync();

    [AssemblyCleanup]
    public static Task StopAsync() => Kafka.DisposeAsync();
}
