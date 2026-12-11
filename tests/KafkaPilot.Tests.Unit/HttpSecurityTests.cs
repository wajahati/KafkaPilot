using System.Security.Claims;
using KafkaPilot.Infrastructure;
using KafkaPilot.McpServer;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class ApiKeyAuthenticatorTests
{
    private static HttpOptions Options(params (string Name, string Key, string? Categories)[] keys) => new()
    {
        Keys = keys.ToDictionary(k => k.Name, k => new KeyOptions { Hash = ApiKeyAuthenticator.HashOf(k.Key), Categories = k.Categories }),
    };

    [Fact]
    public void Hash_is_sha256_hex() =>
        Assert.Equal("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", ApiKeyAuthenticator.HashOf("abc"));

    [Fact]
    public void Generated_keys_are_long_random_and_unique()
    {
        var (first, firstHash) = ApiKeyAuthenticator.Generate();
        var (second, _) = ApiKeyAuthenticator.Generate();

        Assert.NotEqual(first, second);
        Assert.Matches("^kp_[A-Za-z0-9_-]{43}$", first);
        Assert.Equal(ApiKeyAuthenticator.HashOf(first), firstHash);
    }

    [Fact]
    public void The_right_key_identifies_its_owner_and_categories()
    {
        var auth = new ApiKeyAuthenticator(Options(("alice", "k1", "Read,Diagnostics"), ("bob", "k2", null)).Keys);

        var alice = auth.Authenticate("Bearer k1")!;
        var bob = auth.Authenticate("bearer k2")!;   // scheme is case-insensitive

        Assert.Equal(("alice", "Read,Diagnostics"), (alice.Identity!.Name, alice.FindFirst(Caller.CategoriesClaim)!.Value));
        Assert.Equal(("bob", null), (bob.Identity!.Name, bob.FindFirst(Caller.CategoriesClaim)?.Value));
        Assert.True(alice.Identity.IsAuthenticated);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("Bearer")]
    [InlineData("Bearer ")]
    [InlineData("Bearer wrong")]
    [InlineData("Basic k1")]
    [InlineData("k1")]
    public void Anything_else_is_refused(string? header) =>
        Assert.Null(new ApiKeyAuthenticator(Options(("alice", "k1", null)).Keys).Authenticate(header));

    [Fact]
    public void A_key_is_not_accepted_for_a_prefix_or_extension_of_it()
    {
        var auth = new ApiKeyAuthenticator(Options(("alice", "secret-key", null)).Keys);

        Assert.Null(auth.Authenticate("Bearer secret-ke"));
        Assert.Null(auth.Authenticate("Bearer secret-key-x"));
    }
}

public class HttpSecurityTests
{
    private static HttpOptions Valid(string urls = "http://127.0.0.1:8765") => new()
    {
        Urls = urls,
        Keys = new() { ["a"] = new() { Hash = ApiKeyAuthenticator.HashOf("k"), Categories = "Read" } },
    };

    [Fact]
    public void A_sound_configuration_is_accepted() => HttpSecurity.Validate(Valid());

    [Fact]
    public void Without_keys_it_refuses_and_says_how_to_create_one() =>
        Assert.Contains("--generate-key", Assert.Throws<InvalidOperationException>(() => HttpSecurity.Validate(new HttpOptions())).Message);

    [Theory]
    [InlineData("")]
    [InlineData("abc")]
    [InlineData("zz7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")]
    public void A_malformed_hash_is_refused(string hash)
    {
        var options = Valid();
        options.Keys["a"].Hash = hash;

        Assert.Contains("64 hex characters", Assert.Throws<InvalidOperationException>(() => HttpSecurity.Validate(options)).Message);
    }

    [Fact]
    public void An_unknown_category_on_a_key_is_refused()
    {
        var options = Valid();
        options.Keys["a"].Categories = "Read,Root";

        Assert.Contains("unknown category 'Root'", Assert.Throws<InvalidOperationException>(() => HttpSecurity.Validate(options)).Message);
    }

    [Theory]
    [InlineData("http://127.0.0.1:1")]
    [InlineData("http://localhost:1")]
    [InlineData("http://[::1]:1")]
    [InlineData("https://0.0.0.0:1")]       // TLS may listen anywhere
    [InlineData("http://127.0.0.1:1;http://localhost:2")]
    public void Loopback_http_and_any_https_are_accepted(string urls) => HttpSecurity.Validate(Valid(urls));

    [Theory]
    [InlineData("http://0.0.0.0:1")]
    [InlineData("http://192.168.1.5:1")]
    [InlineData("http://example.com:1")]
    [InlineData("http://127.0.0.1:1;http://0.0.0.0:2")]
    public void Plain_http_off_loopback_is_refused_unless_explicitly_allowed(string urls)
    {
        Assert.Contains("Refusing to serve plain HTTP", Assert.Throws<InvalidOperationException>(() => HttpSecurity.Validate(Valid(urls))).Message);

        var allowed = Valid(urls);
        allowed.AllowPlainHttpOnNonLoopback = true;
        HttpSecurity.Validate(allowed);
    }

    [Fact]
    public void An_invalid_url_is_refused() =>
        Assert.Throws<InvalidOperationException>(() => HttpSecurity.Validate(Valid("not a url")));

    [Theory]
    [InlineData("--transport", "http", true)]
    [InlineData("--transport", "HTTP", true)]
    [InlineData("--transport", "stdio", false)]
    public void The_transport_flag_is_recognised(string flag, string value, bool http) =>
        Assert.Equal(http, HttpHost.IsRequested([flag, value]) || (Environment.GetEnvironmentVariable("KafkaPilot__Transport") is "Http" && http));

    [Fact]
    public void The_equals_form_is_recognised() => Assert.True(HttpHost.IsRequested(["--transport=http"]));
}

public class CallerTests
{
    private static ClaimsPrincipal User(string? categories)
    {
        List<Claim> claims = [new(ClaimTypes.Name, "alice")];
        if (categories is not null)
        {
            claims.Add(new(Caller.CategoriesClaim, categories));
        }

        return new(new ClaimsIdentity(claims, "ApiKey"));
    }

    [Fact]
    public void No_user_is_the_trusted_stdio_caller() => Assert.Equal(Caller.Stdio, Caller.From(null));

    [Fact]
    public void An_unauthenticated_principal_is_not_trusted_as_a_named_caller() =>
        Assert.Equal(Caller.Stdio, Caller.From(new ClaimsPrincipal(new ClaimsIdentity())));

    [Fact]
    public void A_key_without_categories_is_limited_only_by_the_global_policy()
    {
        var caller = Caller.From(User(null));

        Assert.Equal("alice", caller.Name);
        Assert.Null(caller.Categories);
    }

    [Fact]
    public void A_key_can_only_narrow_the_global_policy()
    {
        var policy = new ToolPolicy(new() { Categories = "Read,Diagnostics" });
        var reader = Caller.From(User("Read"));
        var wantsMore = Caller.From(User("Read,Messages,Write"));  // Messages and Write are not enabled globally

        Assert.True(policy.IsAllowed("list_topics", reader));
        Assert.False(policy.IsAllowed("run_cluster_diagnostics", reader));
        Assert.False(policy.IsAllowed("inspect_messages", wantsMore));
        Assert.True(policy.IsAllowed("list_topics", wantsMore));
        Assert.Contains("API key 'alice' does not have", policy.Explain("run_cluster_diagnostics", reader));
    }
}
