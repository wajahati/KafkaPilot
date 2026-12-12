using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;
using KafkaPilot.Core;
using KafkaPilot.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace KafkaPilot.Tests.Integration.Secure;

/// <summary>
/// A real single-node KRaft broker that only speaks secured protocols, with ACLs enforced.
/// <list type="bullet">
/// <item>SASL_SSL listener: PLAIN users <c>admin</c> (super user), <c>reader</c> (read ACLs on one topic and group), <c>writer</c> (append to one topic), <c>nobody</c> (no ACLs),
/// and SCRAM-SHA-512 user <c>scram-user</c> (super user).</item>
/// <item>SSL listener that requires a client certificate; <c>CN=mtls-client</c> is a super user.</item>
/// <item>The broker certificate is valid for the name <c>localhost</c> only, signed by a throwaway CA.</item>
/// </list>
/// A fourth, plaintext listener exists inside the container so the fixture can create SCRAM users and ACLs.
/// </summary>
public sealed class SecureKafkaFixture : IAsyncLifetime
{
    public const string Topic = "events";
    public const string Group = "workers";

    /// <summary>A topic the <c>writer</c> principal may append to and nothing else may touch.</summary>
    public const string Outbox = "outbox";
    public const string AdminPassword = "admin-secret";
    public const string ReaderPassword = "reader-secret";
    public const string NobodyPassword = "nobody-secret";
    public const string WriterPassword = "writer-secret";
    public const string ScramPassword = "scram-secret";

    private const string KeystorePassword = "keystore-secret";
    private const string Secrets = "/etc/kafka/secrets";

    private readonly string _directory = Directory.CreateTempSubdirectory("kafkapilot-tls-").FullName;
    private IContainer? _container;

    /// <summary>Host and container port of the SASL_SSL listener (the same number, so advertised addresses work from both sides).</summary>
    public int SaslPort { get; private set; }

    /// <summary>Port of the listener that requires a client certificate.</summary>
    public int MtlsPort { get; private set; }

    /// <summary>PEM file of the authority that signed the broker certificate.</summary>
    public string CaFile { get; private set; } = "";

    /// <summary>PEM file of a different authority that signed nothing the broker uses.</summary>
    public string RogueCaFile { get; private set; } = "";

    public string ClientCertificateFile { get; private set; } = "";

    public string ClientKeyFile { get; private set; } = "";

    /// <summary>Options for a SASL_SSL client that trusts the broker's authority.</summary>
    public KafkaClusterOptions Sasl(string user, string password, string mechanism = "PLAIN", string? host = null) => new()
    {
        BootstrapServers = $"{host ?? "localhost"}:{SaslPort}",
        RequestTimeout = TimeSpan.FromSeconds(10),
        Properties = new()
        {
            ["security.protocol"] = "SASL_SSL",
            ["sasl.mechanism"] = mechanism,
            ["sasl.username"] = user,
            ["sasl.password"] = password,
            ["ssl.ca.location"] = CaFile,
        },
    };

    /// <summary>Options for the listener that requires a client certificate.</summary>
    public KafkaClusterOptions Mtls(bool withClientCertificate = true)
    {
        var options = new KafkaClusterOptions
        {
            BootstrapServers = $"localhost:{MtlsPort}",
            RequestTimeout = TimeSpan.FromSeconds(10),
            Properties = new() { ["security.protocol"] = "SSL", ["ssl.ca.location"] = CaFile },
        };
        if (withClientCertificate)
        {
            options.Properties["ssl.certificate.location"] = ClientCertificateFile;
            options.Properties["ssl.key.location"] = ClientKeyFile;
        }

        return options;
    }

    public async ValueTask InitializeAsync()
    {
        using var ca = TestPki.CreateCa("KafkaPilot Test CA");
        using var rogue = TestPki.CreateCa("KafkaPilot Rogue CA");
        using var broker = TestPki.Issue(ca, "localhost", "localhost", forServer: true);
        using var client = TestPki.Issue(ca, "mtls-client", dnsName: null, forServer: false);

        CaFile = Write("ca.pem", TestPki.CertificatePem(ca));
        RogueCaFile = Write("rogue-ca.pem", TestPki.CertificatePem(rogue));
        ClientCertificateFile = Write("client.pem", TestPki.CertificatePem(client));
        ClientKeyFile = Write("client.key", TestPki.PrivateKeyPem(client));
        var keystore = broker.ExportPkcs12(Pkcs12ExportPbeParameters.Pkcs12TripleDesSha1, KeystorePassword);

        SaslPort = FreePort();
        MtlsPort = FreePort();
        var internalPort = FreePort();
        var controllerPort = FreePort();

        const string plain = "org.apache.kafka.common.security.plain.PlainLoginModule required "
            + $"user_admin=\"{AdminPassword}\" user_reader=\"{ReaderPassword}\" user_nobody=\"{NobodyPassword}\" user_writer=\"{WriterPassword}\";";
        const UnixFileModes readable = UnixFileModes.UserRead | UnixFileModes.GroupRead | UnixFileModes.OtherRead;

        _container = new ContainerBuilder("apache/kafka:4.4.0")
            .WithPortBinding(SaslPort, SaslPort)
            .WithPortBinding(MtlsPort, MtlsPort)
            .WithPortBinding(internalPort, internalPort)
            .WithResourceMapping(keystore, FilePath.Of($"{Secrets}/broker.p12"), 1000, 1000, readable)
            .WithResourceMapping(Encoding.ASCII.GetBytes(TestPki.CertificatePem(ca)), FilePath.Of($"{Secrets}/ca.pem"), 1000, 1000, readable)
            .WithEnvironment("KAFKA_NODE_ID", "1")
            .WithEnvironment("KAFKA_PROCESS_ROLES", "broker,controller")
            .WithEnvironment("KAFKA_CONTROLLER_QUORUM_VOTERS", $"1@localhost:{controllerPort}")
            .WithEnvironment("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .WithEnvironment("KAFKA_LISTENERS", $"SECURE://:{SaslPort},MTLS://:{MtlsPort},INTERNAL://:{internalPort},CONTROLLER://:{controllerPort}")
            .WithEnvironment("KAFKA_ADVERTISED_LISTENERS", $"SECURE://localhost:{SaslPort},MTLS://localhost:{MtlsPort},INTERNAL://localhost:{internalPort}")
            .WithEnvironment("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "SECURE:SASL_SSL,MTLS:SSL,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT")
            .WithEnvironment("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL")
            .WithEnvironment("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN,SCRAM-SHA-512")
            .WithEnvironment("KAFKA_LISTENER_NAME_SECURE_PLAIN_SASL_JAAS_CONFIG", plain)
            .WithEnvironment("KAFKA_LISTENER_NAME_SECURE_SCRAM___SHA___512_SASL_JAAS_CONFIG", "org.apache.kafka.common.security.scram.ScramLoginModule required;")
            .WithEnvironment("KAFKA_LISTENER_NAME_MTLS_SSL_CLIENT_AUTH", "required")
            .WithEnvironment("KAFKA_SSL_KEYSTORE_TYPE", "PKCS12")
            .WithEnvironment("KAFKA_SSL_KEYSTORE_LOCATION", $"{Secrets}/broker.p12")
            .WithEnvironment("KAFKA_SSL_KEYSTORE_PASSWORD", KeystorePassword)
            .WithEnvironment("KAFKA_SSL_KEY_PASSWORD", KeystorePassword)
            .WithEnvironment("KAFKA_SSL_TRUSTSTORE_TYPE", "PEM")
            .WithEnvironment("KAFKA_SSL_TRUSTSTORE_LOCATION", $"{Secrets}/ca.pem")
            .WithEnvironment("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .WithEnvironment("KAFKA_SUPER_USERS", "User:admin;User:scram-user;User:ANONYMOUS;User:CN=mtls-client")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .WithEnvironment("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Kafka Server started"))
            .Build();
        try
        {
            await _container.StartAsync();
        }
        catch (Exception e)
        {
            // The broker's own output is the only useful diagnosis when its configuration is rejected.
            var (stdout, stderr) = await _container.GetLogsAsync();
            throw new InvalidOperationException($"Secured broker did not start: {e.Message}\n{stdout}\n{stderr}", e);
        }

        // Credentials and permissions go in through the plaintext listener, which only exists inside the container.
        var bootstrap = $"localhost:{internalPort}";
        await Run("kafka-configs.sh", "--bootstrap-server", bootstrap, "--alter", "--entity-type", "users", "--entity-name", "scram-user",
            "--add-config", $"SCRAM-SHA-512=[iterations=8192,password={ScramPassword}]");
        await Run("kafka-acls.sh", "--bootstrap-server", bootstrap, "--add", "--allow-principal", "User:reader",
            "--operation", "Describe", "--operation", "Read", "--operation", "DescribeConfigs", "--topic", Topic);
        await Run("kafka-acls.sh", "--bootstrap-server", bootstrap, "--add", "--allow-principal", "User:reader",
            "--operation", "Describe", "--group", Group);

        await Run("kafka-acls.sh", "--bootstrap-server", bootstrap, "--add", "--allow-principal", "User:writer",
            "--operation", "Write", "--operation", "Describe", "--topic", Outbox);

        // Seed through the secured listener, which also exercises the writer end to end.
        using var writer = new KafkaWriter(Sasl("admin", AdminPassword), NullLogger<KafkaWriter>.Instance);
        await writer.CreateTopicAsync(Topic, 2, 1, new Dictionary<string, string>(), CancellationToken.None);
        await writer.CreateTopicAsync(Outbox, 1, 1, new Dictionary<string, string>(), CancellationToken.None);
        for (var partition = 0; partition < 2; partition++)
        {
            for (var i = 0; i < 10; i++)
            {
                await writer.ProduceAsync(Topic, partition, null, Encoding.UTF8.GetBytes($"{i}"), CancellationToken.None);
            }
        }

        // The offsets topic is created on first use, so the very first commit can meet a coordinator that is not ready.
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await writer.CommitOffsetsAsync(Group, [(new TopicPartitionId(Topic, 0), 4L)], CancellationToken.None);
                break;
            }
            catch (Confluent.Kafka.KafkaException e) when (attempt < 20 && e.Error.Code is Confluent.Kafka.ErrorCode.NotCoordinatorForGroup or Confluent.Kafka.ErrorCode.GroupLoadInProgress or Confluent.Kafka.ErrorCode.GroupCoordinatorNotAvailable)
            {
                await Task.Delay(500);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }

        Directory.Delete(_directory, recursive: true);
    }

    private string Write(string name, string content)
    {
        var path = Path.Combine(_directory, name);
        File.WriteAllText(path, content);
        return path;
    }

    private async Task Run(string tool, params string[] arguments)
    {
        var result = await _container!.ExecAsync([$"/opt/kafka/bin/{tool}", .. arguments]);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException($"{tool} failed ({result.ExitCode}): {result.Stderr}");
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
