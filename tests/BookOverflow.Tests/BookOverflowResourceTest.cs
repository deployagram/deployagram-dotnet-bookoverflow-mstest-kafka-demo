using System.Text.Json;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.Core;
using Deployagram.MSTest;
using Deployagram.WireMock;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;
using WireMock.Server;

namespace BookOverflow.Tests;

[TestClass]
public sealed class BookOverflowResourceTest : DeployagramTest
{
    private static readonly string BookJson = """{"name":"Refactoring","edition":"1st","format":"paperback","authors":["Fowler Martin","Beck Kent"]}""";

    [TestMethod]
    public async Task CallCForBook()
    {
        using var classicBooks = WireMockServer.Start();
        new WireMockRecorder(TestRun.Run.Logger!, "BookOverflow", "ClassicBooks").Attach(classicBooks);
        GivenClassicBooksHasABook(classicBooks);

        var response = await WhenAReaderAsksForABook(classicBooks);

        ThenTheReaderGetsTheBook(response);
        ThenTheSuggestionIsPublished();
    }

    // Given: ClassicBooks has a book. The application's call to it must ask for JSON.
    private static void GivenClassicBooksHasABook(WireMockServer classicBooks)
    {
        classicBooks
            .Given(Request.Create().WithPath("/ClassicBooks/random").WithHeader("Accept", "application/json").UsingGet())
            .RespondWith(Response.Create().WithStatusCode(200).WithHeader("Content-Type", "application/json").WithBody(BookJson));
    }

    // When: a reader asks BookOverflow over HTTP for a suggestion for their email.
    private static async Task<(int Status, string Body)> WhenAReaderAsksForABook(WireMockServer classicBooks)
    {
        await using var app = await BookOverflowTestServer.StartAsync(new Uri(classicBooks.Url!));
        var url = new Uri($"{app.Url}BookOverflow/suggestion?email={Uri.EscapeDataString(BookOverflowEnvironment.Email)}");
        using var http = new HttpClient();
        var result = await Inbound.GetAsync(TestRun.Run.Logger!, http, BookOverflowEnvironment.Caller, BookOverflowEnvironment.CalleeName, url);
        return (result.Status, result.Body);
    }

    // Then: the reader gets the book back, as JSON.
    private static void ThenTheReaderGetsTheBook((int Status, string Body) response)
    {
        Assert.AreEqual(200, response.Status);
        Assert.AreEqual(JsonDocument.Parse(BookJson).RootElement.ToString(), JsonDocument.Parse(response.Body).RootElement.ToString());
    }

    // Then: the suggestion for the reader is on the topic, as an Avro message.
    private static void ThenTheSuggestionIsPublished()
    {
        var kafka = TestRun.Run.Kafka;
        using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                GroupId = "bookoverflow-test-" + Guid.NewGuid(),
                AutoOffsetReset = AutoOffsetReset.Earliest,
            })
            .Build();
        consumer.Subscribe(BookOverflowEnvironment.Topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(20));
        Assert.IsNotNull(result, "No message was published.");

        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var value = deserializer.DeserializeAsync(result.Message.Value, false, new SerializationContext(MessageComponentType.Value, BookOverflowEnvironment.Topic)).GetAwaiter().GetResult();
        Assert.AreEqual(BookOverflowEnvironment.Email, value["email"]);
        var suggestion = (GenericRecord)value["suggestion"];
        Assert.AreEqual("Refactoring", suggestion["name"]);
        Assert.AreEqual("1st", suggestion["edition"]);
        Assert.AreEqual("paperback", suggestion["format"]);
    }
}
