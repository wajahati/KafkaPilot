using Confluent.Kafka;
using KafkaPilot.Infrastructure;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class ClientErrorsTests
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(30);

    private static KafkaException TimedOut() => new(new Error(ErrorCode.Local_TimedOut, "Local: Timed out"));

    private static Task<int> Fails(Exception e) => Task.FromException<int>(e);

    [Fact]
    public async Task Failures_are_left_alone_when_no_reason_was_recorded()
    {
        var original = TimedOut();

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => new ClientErrors(Window).RunAsync(() => Fails(original)));

        Assert.Same(original, thrown);
    }

    [Fact]
    public async Task A_client_side_failure_gets_the_recorded_reason_and_keeps_its_code_and_cause()
    {
        var errors = new ClientErrors(Window);
        errors.Record(new Error(ErrorCode.Local_Authentication, "SASL authentication error: Authentication failed"));
        var original = TimedOut();

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => errors.RunAsync(() => Fails(original)));

        Assert.Equal(ErrorCode.Local_TimedOut, thrown.Error.Code);
        Assert.Equal("Local: Timed out (SASL authentication error: Authentication failed)", thrown.Error.Reason);
        Assert.Same(original, thrown.InnerException);
    }

    [Fact]
    public async Task Timeouts_get_the_reason_too()
    {
        var errors = new ClientErrors(Window);
        errors.Record(new Error(ErrorCode.Local_Ssl, "SSL handshake failed"));

        var thrown = await Assert.ThrowsAsync<TimeoutException>(() => errors.RunAsync(() => Fails(new TimeoutException("No records within 10 s."))));

        Assert.Equal("No records within 10 s. (SSL handshake failed)", thrown.Message);
    }

    [Fact]
    public async Task All_brokers_down_is_never_taken_as_the_reason()
    {
        var errors = new ClientErrors(Window);
        errors.Record(new Error(ErrorCode.Local_Ssl, "SSL handshake failed"));
        errors.Record(new Error(ErrorCode.Local_AllBrokersDown, "1/1 brokers are down"));

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => errors.RunAsync(() => Fails(TimedOut())));

        Assert.Contains("SSL handshake failed", thrown.Message);
        Assert.DoesNotContain("brokers are down", thrown.Message);
    }

    [Fact]
    public async Task Broker_errors_already_say_what_is_wrong_and_are_not_changed()
    {
        var errors = new ClientErrors(Window);
        errors.Record(new Error(ErrorCode.Local_Authentication, "unrelated"));
        var original = new KafkaException(new Error(ErrorCode.GroupAuthorizationFailed, "Broker: Group authorization failed"));

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => errors.RunAsync(() => Fails(original)));

        Assert.Same(original, thrown);
    }

    [Fact]
    public async Task An_old_reason_is_not_blamed_for_a_new_failure()
    {
        var errors = new ClientErrors(TimeSpan.FromMilliseconds(20));
        errors.Record(new Error(ErrorCode.Local_Authentication, "old problem"));
        await Task.Delay(100, TestContext.Current.CancellationToken);

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => errors.RunAsync(() => Fails(TimedOut())));

        Assert.DoesNotContain("old problem", thrown.Message);
    }

    [Fact]
    public async Task An_explained_failure_is_not_explained_again_by_an_outer_client()
    {
        var inner = new ClientErrors(Window);
        inner.Record(new Error(ErrorCode.Local_Authentication, "inner reason"));
        var outer = new ClientErrors(Window);
        outer.Record(new Error(ErrorCode.Local_Ssl, "outer reason"));

        var thrown = await Assert.ThrowsAsync<KafkaException>(() => outer.RunAsync(() => inner.RunAsync(() => Fails(TimedOut()))));

        Assert.Contains("inner reason", thrown.Message);
        Assert.DoesNotContain("outer reason", thrown.Message);
    }
}
