using System.Text.Json;
using KafkaPilot.McpServer;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class PolicyTests
{
    private static ToolPolicy Policy(string categories = "Read,Diagnostics,Messages", string denied = "") => new(new() { Categories = categories, DeniedTools = denied });

    [Fact]
    public void Defaults_allow_read_diagnostics_and_messages_but_never_writes()
    {
        var policy = new ToolPolicy(new());

        Assert.True(policy.IsAllowed("list_topics"));
        Assert.True(policy.IsAllowed("run_consumer_group_diagnostics"));
        Assert.True(policy.IsAllowed("inspect_messages"));
        Assert.False(policy.IsAllowed("delete_topic"));  // not in the table: denied
        Assert.False(policy.IsAllowed("create_topic"));
    }

    [Theory]
    [InlineData("Read", "list_topics", true)]
    [InlineData("Read", "run_cluster_diagnostics", false)]
    [InlineData("Read", "inspect_messages", false)]
    [InlineData("Read,Diagnostics", "generate_incident_report", true)]
    [InlineData("read, diagnostics", "generate_incident_report", true)]
    [InlineData("", "list_topics", false)]
    public void Categories_decide_access(string categories, string tool, bool allowed) =>
        Assert.Equal(allowed, Policy(categories).IsAllowed(tool));

    [Fact]
    public void A_denied_tool_is_refused_even_when_its_category_is_enabled()
    {
        var policy = Policy(denied: "list_topics ,describe_cluster");

        Assert.False(policy.IsAllowed("list_topics"));
        Assert.False(policy.IsAllowed("describe_cluster"));
        Assert.True(policy.IsAllowed("list_brokers"));
    }

    [Fact]
    public void Unknown_category_names_fail_loudly() =>
        Assert.Contains("Unknown tool category 'Admin'", Assert.Throws<InvalidOperationException>(() => Policy("Read,Admin")).Message);

    [Theory]
    [InlineData("list_topics", "Read")]
    [InlineData("generate_incident_report", "Diagnostics")]
    [InlineData("search_messages", "Messages")]
    public void Refusals_name_the_category_and_the_setting_to_change(string tool, string category) =>
        Assert.Contains($"needs the {category} category", Policy("Write").Explain(tool));

    [Fact]
    public void Unlisted_tools_are_explained_as_denied() =>
        Assert.Contains("not covered by the authorization policy", Policy().Explain("drop_everything"));
}

public class ArgumentSanitizerTests
{
    private static Dictionary<string, JsonElement> Args(string json) =>
        JsonDocument.Parse(json).RootElement.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.Clone());

    [Fact]
    public void Resource_names_are_kept()
    {
        var result = ArgumentSanitizer.Sanitize(Args("""{"topic":"orders","partition":3}"""));

        Assert.Equal(("orders", "3"), (result["topic"], result["partition"]));
    }

    [Theory]
    [InlineData("query")]
    [InlineData("Value")]
    [InlineData("payload")]
    [InlineData("password")]
    public void Arguments_that_may_carry_content_are_replaced_by_their_length(string name)
    {
        var result = ArgumentSanitizer.Sanitize(Args($$"""{"{{name}}":"hunter2-secret"}"""));

        Assert.Equal("[withheld, 14 characters]", result[name]);
        Assert.DoesNotContain("hunter2", result[name]);
    }

    [Fact]
    public void Long_values_are_cut() =>
        Assert.Equal(203, ArgumentSanitizer.Sanitize(Args($$"""{"topic":"{{new string('x', 500)}}"}"""))["topic"].Length);

    [Fact]
    public void No_arguments_is_an_empty_result() => Assert.Empty(ArgumentSanitizer.Sanitize(null));
}
