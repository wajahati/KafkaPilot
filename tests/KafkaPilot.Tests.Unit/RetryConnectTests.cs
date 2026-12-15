using Confluent.Kafka;
using KafkaPilot.Infrastructure;
using Xunit;

namespace KafkaPilot.Tests.Unit;

public class RetryConnectTests
{
    private static KafkaException Failure(ErrorCode code) => new(new Error(code, "Local: Broker transport failure"));

    [Fact]
    public void A_connect_that_fails_twice_is_repeated_until_it_works()
    {
        var calls = 0;

        var result = KafkaReader.RetryConnect(() => ++calls < 3 ? throw Failure(ErrorCode.Local_Transport) : calls);

        Assert.Equal(3, result);
    }

    [Fact]
    public void The_third_failure_is_not_swallowed()
    {
        var calls = 0;

        var thrown = Assert.Throws<KafkaException>(() => KafkaReader.RetryConnect<int>(() => { calls++; throw Failure(ErrorCode.Local_AllBrokersDown); }));

        Assert.Equal((3, ErrorCode.Local_AllBrokersDown), (calls, thrown.Error.Code));
    }

    [Fact]
    public void A_failure_that_took_a_second_is_a_real_one_and_is_not_repeated()
    {
        var calls = 0;

        Assert.Throws<KafkaException>(() => KafkaReader.RetryConnect<int>(() => { calls++; Thread.Sleep(1100); throw Failure(ErrorCode.Local_Transport); }));

        Assert.Equal(1, calls);
    }

    [Fact]
    public void Other_failures_are_not_repeated()
    {
        var calls = 0;

        Assert.Throws<KafkaException>(() => KafkaReader.RetryConnect<int>(() => { calls++; throw Failure(ErrorCode.Local_TimedOut); }));

        Assert.Equal(1, calls);
    }
}
