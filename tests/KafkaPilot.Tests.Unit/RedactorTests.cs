using System.Text;
using KafkaPilot.Core;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class RedactorTests
{
    private static readonly MessageRedactor Redactor = new(new MessageOptions());

    private static RedactedText R(string text) => Redactor.Redact(Encoding.UTF8.GetBytes(text));

    [Fact]
    public void Null_is_empty_text() => Assert.Equal(("", 0, false), (Redactor.Redact(null).Text, Redactor.Redact(null).Redactions, Redactor.Redact(null).Truncated));

    [Fact]
    public void Plain_text_is_unchanged() => Assert.Equal(("order 1234 shipped to Lisbon", 0), (R("order 1234 shipped to Lisbon").Text, R("order 1234 shipped to Lisbon").Redactions));

    [Fact]
    public void Json_fields_with_sensitive_names_are_masked_at_any_depth()
    {
        var result = R("""{"user":"alice","password":"hunter2","profile":{"apiKey":"k-123","city":"Lisbon"},"items":[{"token":"t-1","sku":"a"}]}""");

        Assert.DoesNotContain("hunter2", result.Text);
        Assert.DoesNotContain("k-123", result.Text);
        Assert.DoesNotContain("t-1", result.Text);
        Assert.Contains("Lisbon", result.Text);
        Assert.Contains("alice", result.Text);
        Assert.Equal(3, result.Redactions);
    }

    [Fact]
    public void Sensitive_field_names_match_case_insensitively_and_as_substrings()
    {
        var result = R("""{"userPassword":"x1","ACCESS_TOKEN":"x2","clientSecret":"x3"}""");

        Assert.DoesNotContain("x1", result.Text);
        Assert.DoesNotContain("x2", result.Text);
        Assert.DoesNotContain("x3", result.Text);
    }

    [Theory]
    [InlineData("contact alice@example.com today", "alice@example.com", "[REDACTED:email]")]
    [InlineData("jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig_abc-123 end", "eyJhbGciOiJIUzI1NiJ9", "[REDACTED:jwt]")]
    [InlineData("Authorization: Bearer abc123.def456", "abc123.def456", "[REDACTED:")]
    [InlineData("key AKIAIOSFODNN7EXAMPLE used", "AKIAIOSFODNN7EXAMPLE", "[REDACTED:aws key]")]
    [InlineData("ssn 123-45-6789 on file", "123-45-6789", "[REDACTED:ssn]")]
    [InlineData("login with password=hunter2 failed", "hunter2", "[REDACTED:assignment]")]
    [InlineData("api_key: sk_live_abcdef", "sk_live_abcdef", "[REDACTED:assignment]")]
    [InlineData("-----BEGIN RSA PRIVATE KEY-----\nMIIBOgIBAAJBAK\n-----END RSA PRIVATE KEY-----", "MIIBOgIBAAJBAK", "[REDACTED:private key]")]
    public void Sensitive_patterns_are_replaced(string input, string secret, string marker)
    {
        var result = R(input);

        Assert.DoesNotContain(secret, result.Text);
        Assert.Contains(marker, result.Text);
        Assert.True(result.Redactions >= 1);
    }

    [Theory]
    [InlineData("card 4111 1111 1111 1111 charged", true)]   // valid Luhn
    [InlineData("card 4111-1111-1111-1111 charged", true)]
    [InlineData("card 5555555555554444 charged", true)]
    [InlineData("order 1234 5678 9012 3456 shipped", false)]  // fails Luhn: an order number, not a card
    [InlineData("tracking 12345678901234567 ok", false)]
    public void Card_numbers_are_redacted_only_when_they_pass_the_luhn_check(string input, bool redacted) =>
        Assert.Equal(redacted, R(input).Text.Contains("[REDACTED:card]"));

    [Fact]
    public void Long_content_is_truncated_and_says_so_and_keeps_the_original_size()
    {
        var result = R(new string('a', 5000));

        Assert.Equal((1024, true, 5000), (result.Text.Length, result.Truncated, result.SizeBytes));
    }

    [Fact]
    public void Truncation_never_leaves_half_a_character()
    {
        var result = Redactor.Redact(Encoding.UTF8.GetBytes(new string('é', 3000)), 1001); // odd limit lands inside a two-byte character

        Assert.True(result.Truncated);
        Assert.DoesNotContain('�', result.Text);
        Assert.All(result.Text, c => Assert.Equal('é', c));
    }

    [Fact]
    public void Truncated_json_is_still_pattern_redacted()
    {
        var json = "{\"note\":\"mail me at bob@example.com\",\"pad\":\"" + new string('x', 2000) + "\"}";
        var result = Redactor.Redact(Encoding.UTF8.GetBytes(json));

        Assert.True(result.Truncated);
        Assert.DoesNotContain("bob@example.com", result.Text);
    }

    [Fact]
    public void Binary_content_is_described_and_never_shown()
    {
        var result = Redactor.Redact([0xFF, 0xFE, 0x00, 0x41]);

        Assert.Equal("[binary data, 4 bytes]", result.Text);
    }

    [Fact]
    public void Header_values_are_masked_whole_for_credential_like_names_and_kept_otherwise()
    {
        Assert.Equal("[REDACTED]", Redactor.RedactHeader("Authorization", Encoding.UTF8.GetBytes("Bearer x")).Text);
        Assert.Equal("[REDACTED]", Redactor.RedactHeader("x-api-key", Encoding.UTF8.GetBytes("k")).Text);
        Assert.Equal("TimeoutException", Redactor.RedactHeader("error-type", Encoding.UTF8.GetBytes("TimeoutException")).Text);
    }

    [Fact]
    public void Matching_is_linear_on_hostile_input()
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();

        R(new string('a', 1024) + "@" + new string('b', 1024));

        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(1));
    }
}

public class TopicAllowListTests
{
    [Theory]
    [InlineData("orders", "orders", true)]
    [InlineData("orders", "orders2", false)]
    [InlineData("orders,payments", "payments", true)]
    [InlineData("*-dlq", "orders-dlq", true)]
    [InlineData("*-dlq", "orders", false)]
    [InlineData("order*", "orders-dlq", true)]
    [InlineData("*", "anything", true)]
    [InlineData("a.b", "aXb", false)]    // '.' is a literal dot
    [InlineData("", "orders", false)]    // empty allows nothing
    [InlineData(" orders , payments ", "payments", true)]
    public void Patterns_match_whole_names(string patterns, string topic, bool allowed) =>
        Assert.Equal(allowed, new TopicAllowList(patterns).IsAllowed(topic));

    [Theory]
    [InlineData("*", "__consumer_offsets")]
    [InlineData("__*", "__transaction_state")]
    public void Internal_topics_are_never_allowed(string patterns, string topic) =>
        Assert.False(new TopicAllowList(patterns).IsAllowed(topic));
}
