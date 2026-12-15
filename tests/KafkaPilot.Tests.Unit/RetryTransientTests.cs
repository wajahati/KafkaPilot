using Confluent.Kafka;
using KafkaPilot.Infrastructure;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class RetryTransientTests
{
    private static KafkaException Failure(ErrorCode code) => new(new Error(code, "Local: Broker transport failure"));

    [Fact]
    public void A_connect_that_fails_twice_is_repeated_until_it_works()
    {
        var calls = 0;

        var result = KafkaReader.RetryTransient(() => ++calls < 3 ? throw Failure(ErrorCode.Local_Transport) : calls);

        Assert.Equal(3, result);
    }

    [Fact]
    public void The_third_failure_is_not_swallowed()
    {
        var calls = 0;

        var thrown = Assert.Throws<KafkaException>(() => KafkaReader.RetryTransient<int>(() => { calls++; throw Failure(ErrorCode.Local_AllBrokersDown); }));

        Assert.Equal((3, ErrorCode.Local_AllBrokersDown), (calls, thrown.Error.Code));
    }

    [Fact]
    public void A_failure_that_took_a_second_is_a_real_one_and_is_not_repeated()
    {
        var calls = 0;

        Assert.Throws<KafkaException>(() => KafkaReader.RetryTransient<int>(() => { calls++; Thread.Sleep(1100); throw Failure(ErrorCode.Local_Transport); }));

        Assert.Equal(1, calls);
    }

    [Fact]
    public void Other_failures_are_not_repeated()
    {
        var calls = 0;

        Assert.Throws<KafkaException>(() => KafkaReader.RetryTransient<int>(() => { calls++; throw Failure(ErrorCode.Local_TimedOut); }));

        Assert.Equal(1, calls);
    }

    [Fact]
    public void A_group_coordinator_that_is_still_loading_is_waited_for()
    {
        var calls = 0;

        var result = KafkaReader.RetryTransient(() => ++calls < 5 ? throw Failure(ErrorCode.GroupLoadInProgress) : calls);

        Assert.Equal(5, result);
    }

    [Theory]
    [InlineData(ErrorCode.GroupLoadInProgress)]
    [InlineData(ErrorCode.GroupCoordinatorNotAvailable)]
    [InlineData(ErrorCode.NotCoordinatorForGroup)]
    public void A_coordinator_error_that_does_not_clear_is_thrown_after_six_attempts(ErrorCode code)
    {
        var calls = 0;

        var thrown = Assert.Throws<KafkaException>(() => KafkaReader.RetryTransient<int>(() => { calls++; throw Failure(code); }));

        Assert.Equal((6, code), (calls, thrown.Error.Code));
    }

    // FindGroup

    private static GroupInfo Group(string id) => new(new BrokerMetadata(1, "h", 9092), id, new Error(ErrorCode.NoError), "Stable", "consumer", "range", []);

    [Fact]
    public void A_group_that_first_comes_back_empty_is_found_on_a_later_read()
    {
        var calls = 0;

        var found = KafkaReader.FindGroup(() => ++calls < 3 ? null : Group("g"), "g", attempts: 4, delay: TimeSpan.Zero);

        Assert.Equal(("g", 3), (found?.Group, calls));
    }

    [Fact]
    public void A_group_is_missing_only_when_every_read_came_back_empty()
    {
        var calls = 0;

        var found = KafkaReader.FindGroup(() => { calls++; return null; }, "g", attempts: 4, delay: TimeSpan.Zero);

        Assert.Equal((null, 4), (found, calls));
    }

    [Fact]
    public void A_read_that_returns_another_group_does_not_count_as_found()
    {
        var calls = 0;

        var found = KafkaReader.FindGroup(() => { calls++; return Group("other"); }, "g", attempts: 3, delay: TimeSpan.Zero);

        Assert.Equal((null, 3), (found, calls));
    }
}
