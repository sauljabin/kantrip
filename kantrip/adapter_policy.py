"""Apply each supported client's argument policy and inject its profile configuration.

Direct commands and shell-shim guards share these rules. Every client keeps its
native argument grammar in an explicit function; the descriptors in
`kantrip.adapters` only select which function applies.
"""

from __future__ import annotations

from collections.abc import Mapping, MutableMapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from kantrip.registry import CONFLUENT_PROVIDER, RegistryConnection

KAF_EXECUTABLES = frozenset({"kaf"})
# kaf reads `KAF_<OPTION>` for its global options, including the cluster,
# brokers, Registry, tunnel, and configuration file, and `KAF_KUBECTL_PLUGIN`
# makes it discover clusters in Kubernetes; children run without any of them.
KAF_ENVIRONMENT_PREFIX = "KAF_"
KAFUI_EXECUTABLES = frozenset({"kafui"})
# kafui reads `$HOME/.config/kafui/config.yaml`, which can define whole clusters,
# and its preferences from `$XDG_CONFIG_HOME`; a missing file is fine, an
# unreadable one is fatal. It runs under an empty private home instead, and
# this mask keeps what it writes there private to the session.
KAFUI_UMASK = 0o077
KASKADE_EXECUTABLES = frozenset({"kaskade"})
KCL_EXECUTABLES = frozenset({"kcl"})
# kcl reads `KCL_<KEY>` overrides and config-file selectors from its environment;
# sessions strip them and select the private file through this variable.
KCL_ENVIRONMENT_PREFIX = "KCL_"
KCL_CONFIG_PATH_VARIABLE = "KCL_CONFIG_PATH"
KCAT_EXECUTABLES = frozenset({"kcat", "kafkacat"})
KCAT_CONFIG_VARIABLE = "KCAT_CONFIG"
_JAVA_OPTION_VARIABLES = ("KAFKA_OPTS", "SCHEMA_REGISTRY_OPTS")
KAFKA_CONSOLE_CONSUMER_EXECUTABLES = frozenset(
    {"kafka-console-consumer", "kafka-console-consumer.sh"}
)
KAFKA_CONSOLE_PRODUCER_EXECUTABLES = frozenset(
    {"kafka-console-producer", "kafka-console-producer.sh"}
)
SCHEMA_REGISTRY_CONSUMER_EXECUTABLES = frozenset(
    {
        "kafka-avro-console-consumer",
        "kafka-json-schema-console-consumer",
        "kafka-protobuf-console-consumer",
    }
)
SCHEMA_REGISTRY_PRODUCER_EXECUTABLES = frozenset(
    {
        "kafka-avro-console-producer",
        "kafka-json-schema-console-producer",
        "kafka-protobuf-console-producer",
    }
)
SCHEMA_REGISTRY_EXECUTABLES = (
    SCHEMA_REGISTRY_CONSUMER_EXECUTABLES | SCHEMA_REGISTRY_PRODUCER_EXECUTABLES
)
KAFKA_TOPICS_EXECUTABLES = frozenset({"kafka-topics", "kafka-topics.sh"})
KAFKA_CONSUMER_GROUPS_EXECUTABLES = frozenset({"kafka-consumer-groups", "kafka-consumer-groups.sh"})
KAFKA_CONFIGS_EXECUTABLES = frozenset({"kafka-configs", "kafka-configs.sh"})
KAFKA_ACLS_EXECUTABLES = frozenset({"kafka-acls", "kafka-acls.sh"})
KAFKA_BROKER_API_VERSIONS_EXECUTABLES = frozenset(
    {"kafka-broker-api-versions", "kafka-broker-api-versions.sh"}
)


class AdapterError(ValueError):
    """Raised when command arguments conflict with a selected profile."""


@dataclass(frozen=True)
class ClientConfiguration:
    """Private session values and files that adapters inject into native clients."""

    bootstrap_servers: str
    java_config: Path
    librdkafka_config: Path
    kaskade_config: Path
    kaskade_registry_config: Path
    schema_registry_java_config: Path | None = None
    registry_oauth_ssl_cert_file: Path | None = None
    kaf_config: Path | None = None
    kcl_config: Path | None = None
    kafui_home: Path | None = None
    # JVM options Kafka's Java OAuth login needs; None without OAuth.
    java_oauth_options: str | None = None


@dataclass(frozen=True)
class RegistryConsoleOptions:
    """Options through which a Confluent Registry console receives its Registry."""

    config_option: str
    property_option: str


@dataclass(frozen=True)
class JavaCommand:
    """How one Apache/Confluent Java tool receives the profile and what it rejects."""

    config_option: str
    alternate_connection_options: tuple[str, ...] = ()
    group_id_property_options: frozenset[str] = frozenset()
    registry_console: RegistryConsoleOptions | None = None
    bootstrap_option: str = "--bootstrap-server"

    @property
    def connection_options(self) -> tuple[str, ...]:
        """Profile-owned options, in the order the argument policy reports them."""
        registry_config = (
            (self.registry_console.config_option,) if self.registry_console is not None else ()
        )
        return (
            self.bootstrap_option,
            self.config_option,
            *registry_config,
            *self.alternate_connection_options,
        )


_CONSOLE_CONSUMER = JavaCommand(
    "--consumer.config",
    ("--command-config",),
    group_id_property_options=frozenset({"--command-property", "--consumer-property"}),
)
_CONSOLE_PRODUCER = JavaCommand("--producer.config", ("--command-config", "--broker-list"))
JAVA_COMMANDS: Mapping[str, JavaCommand] = {
    **dict.fromkeys(KAFKA_CONSOLE_CONSUMER_EXECUTABLES, _CONSOLE_CONSUMER),
    **dict.fromkeys(KAFKA_CONSOLE_PRODUCER_EXECUTABLES, _CONSOLE_PRODUCER),
    **dict.fromkeys(
        SCHEMA_REGISTRY_CONSUMER_EXECUTABLES,
        replace(
            _CONSOLE_CONSUMER,
            registry_console=RegistryConsoleOptions("--formatter-config", "--formatter-property"),
        ),
    ),
    **dict.fromkeys(
        SCHEMA_REGISTRY_PRODUCER_EXECUTABLES,
        replace(
            _CONSOLE_PRODUCER,
            registry_console=RegistryConsoleOptions("--reader-config", "--reader-property"),
        ),
    ),
    **dict.fromkeys(
        KAFKA_TOPICS_EXECUTABLES | KAFKA_CONSUMER_GROUPS_EXECUTABLES,
        JavaCommand("--command-config", ("--zookeeper",)),
    ),
    **dict.fromkeys(
        KAFKA_CONFIGS_EXECUTABLES,
        JavaCommand("--command-config", ("--zookeeper", "--bootstrap-controller")),
    ),
    **dict.fromkeys(
        KAFKA_ACLS_EXECUTABLES,
        JavaCommand(
            "--command-config",
            ("--authorizer", "--authorizer-properties", "--bootstrap-controller"),
        ),
    ),
    **dict.fromkeys(KAFKA_BROKER_API_VERSIONS_EXECUTABLES, JavaCommand("--command-config")),
}
KAFKA_EXECUTABLES = frozenset(JAVA_COMMANDS)

KCAT_SCHEMA_REGISTRY_SIGNAL = "schema-registry"
_KCAT_CONNECTION_OPTIONS = frozenset({"-F", "-r", "-b"})
_KCAT_FLAG_OPTIONS = frozenset("CPLQqvEVhlTZeJOuU")
_KCAT_VALUE_OPTIONS = frozenset("GtpbDKcmFXdzkHofsr")
_KASKADE_COMMANDS = frozenset({"admin", "consumer", "producer"})
# `-k registry` and `-v registry` read the `[registry]` section in these commands.
_KASKADE_REGISTRY_COMMANDS = frozenset({"consumer", "producer"})
# `--aws` replaces the profile's authentication with Amazon MSK IAM.
_KASKADE_CONNECTION_OPTIONS = frozenset({"--aws", "--bootstrap-server", "--config-file"})
# Producer `--registry` properties that choose or register a schema, globally or
# scoped with `key.` or `value.`; none selects the Registry or its credentials.
_KASKADE_PRODUCER_REGISTRY_PROPERTIES = frozenset(
    {
        "auto.register.schemas",
        "normalize.schemas",
        "use.latest.version",
        "use.schema.id",
        "protobuf.message",
        "apicurio.registry.auto-register",
        "apicurio.registry.find-latest",
        "apicurio.registry.artifact.group-id",
        "apicurio.registry.artifact.artifact-id",
        "apicurio.registry.artifact.version",
    }
)


@dataclass(frozen=True)
class _ClientOptions:
    """One client's profile-owned options and the options that take no value.

    kafui (cobra) and kaf (clap) share this grammar: every other short option
    takes a value, which ends a combined group, and every other long option
    without `=` takes the next argument.
    """

    client: str
    connection: frozenset[str]
    connection_short: Mapping[str, str]
    boolean_short: frozenset[str]
    boolean_long: frozenset[str]


_KAF_FAMILY_CONNECTION_SHORT_OPTIONS = {"b": "--brokers", "c": "--cluster"}
# kaf v1.0.0 (crates/kaf-cli/src/main.rs): global options that select a cluster,
# configuration, Registry, tunnel, or Kubernetes discovery; the global flags,
# the short flags of every command, and the `mcp` flags, so the command after
# them is found as clap finds it.
_KAF_OPTIONS = _ClientOptions(
    "kaf",
    frozenset(
        {
            "--config",
            "--brokers",
            "--cluster",
            "--schema-registry",
            "--via",
            "--kube-context",
            "--kube-namespace",
        }
    ),
    _KAF_FAMILY_CONNECTION_SHORT_OPTIONS,
    frozenset("0fhvyV"),
    frozenset(
        {
            "--all-clusters",
            "--allow-admin",
            "--allow-write",
            "--follow",
            "--help",
            "--no-headers",
            "--noconfirm",
            "--verbose",
            "--version",
            "--yes",
        }
    ),
)
# kaf commands that change kaf's configuration, discover clusters outside the
# profile, or start an app outside the session; `mcp install` saves the
# session's private configuration path in another client's settings.
_KAF_REJECTED_COMMANDS = {
    "config": "kaf config commands cannot change or save the selected Kantrip profile",
    "k8s": "kaf k8s discovers clusters outside the selected Kantrip profile",
    "desktop": "kaf desktop starts an app outside the Kantrip session",
}
_KAF_MCP_INSTALL = ("mcp", "install")
# kafui v0.1.38 (cmd/kafui) reads kaf 0.2's configuration and its persistent
# options that select a cluster or configuration.
_KAFUI_OPTIONS = _ClientOptions(
    "kafui",
    frozenset({"--config", "--brokers", "--cluster", "--schema-registry"}),
    _KAF_FAMILY_CONNECTION_SHORT_OPTIONS,
    frozenset("hv"),
    frozenset({"--help", "--mock", "--read-only", "--verbose"}),
)
# kcl v0.20.0 (client/client.go, main.go): persistent options that replace or bypass
# the profile, the `-X` keys a session may still set, the root options that take a
# value (so the command after them is found as cobra finds it), and every short
# option that is a boolean in some command; any other short option takes a value.
_KCL_CONNECTION_OPTIONS = frozenset(
    {
        "--bootstrap-servers",
        "--config-env-prefix",
        "--config-path",
        "--no-config-file",
        "--profile",
        "--registry",
    }
)
_KCL_CONNECTION_SHORT_OPTIONS = {"B": "--bootstrap-servers", "C": "--profile", "R": "--registry"}
_KCL_CONFIG_OPTION = "--config-opt"
_KCL_CONFIG_SHORT_OPTION = "X"
_KCL_SAFE_CONFIG_KEYS = frozenset(
    {"broker_timeout", "dial_timeout", "retry_timeout", "help", "list"}
)
_KCL_ROOT_VALUE_OPTIONS = frozenset({"--as-version", "--format", "--log-file", "--log-level"})
_KCL_BOOLEAN_SHORT_OPTIONS = frozenset("dHhijmrvyZ")
_KCL_PROFILE_COMMANDS = frozenset({"myconfig", "profile"})
_SAFE_RUNTIME_KAFKA_PROPERTIES = frozenset({"group.id", "broker.address.family"})
_KAFKA_CLIENT_PROPERTY_OPTIONS = frozenset(
    {"--command-property", "--consumer-property", "--producer-property"}
)
_KAFKA_FORMAT_PROPERTY_OPTIONS = frozenset(
    {"--property", "--formatter-property", "--reader-property"}
)
_PROFILE_PROPERTY_PREFIXES = (
    "sasl.",
    "ssl.",
    "https.",
    "schema.registry.",
    "basic.auth.",
    "bearer.auth.",
    "apicurio.registry.",
)
_PROFILE_PROPERTY_NAMES = frozenset(
    {"bootstrap.servers", "security.protocol", "broker.list", "metadata.broker.list"}
)


def check_java_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject Java tool arguments that would replace the profile connection."""
    _reject_java_overrides(executable, arguments, JAVA_COMMANDS[executable])
    return None


def check_kcat_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject kcat overrides and signal when its Avro deserializer needs the Registry."""
    options = _reject_kcat_overrides(executable, arguments)
    return KCAT_SCHEMA_REGISTRY_SIGNAL if _kcat_uses_schema_registry(options) else None


def check_kaskade_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject Kaskade overrides in a command's arguments; the first argument names it."""
    del executable
    if arguments:
        _reject_kaskade_overrides(arguments[0], arguments[1:])
    return None


def check_kaf_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject kaf options and commands that replace, persist, or leave the profile."""
    del executable
    _reject_kaf_overrides(arguments)
    return None


def check_kafui_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject kafui options that select another cluster, broker, or configuration."""
    del executable
    _reject_option_overrides(_KAFUI_OPTIONS, arguments)
    return None


def check_kcl_arguments(executable: str, arguments: Sequence[str]) -> str | None:
    """Reject kcl options, `-X` keys, and profile commands that replace the profile."""
    del executable
    _reject_kcl_overrides(arguments)
    return None


def prepare_java_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Inject the bootstrap servers and private Java configuration file."""
    executable = Path(prepared[0]).name
    command = JAVA_COMMANDS[executable]
    _reject_java_overrides(executable, prepared[1:], command)
    selected_config_path = configuration.java_config
    registry_arguments: tuple[str, ...] = ()
    if command.registry_console is not None:
        connection = require_registry_console_registry(executable, registry)
        if configuration.schema_registry_java_config is None:
            raise AdapterError(
                f"{executable} requires a private Schema Registry client configuration"
            )
        selected_config_path = configuration.schema_registry_java_config
        registry_arguments = (
            command.registry_console.config_option,
            str(selected_config_path),
            command.registry_console.property_option,
            f"schema.registry.url={connection.url}",
        )
    return [
        prepared[0],
        command.bootstrap_option,
        configuration.bootstrap_servers,
        command.config_option,
        str(selected_config_path),
        *registry_arguments,
        *prepared[1:],
    ]


def prepare_kcat_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Pass the Registry URL to kcat's Avro deserializer; `KCAT_CONFIG` carries the rest."""
    del configuration
    executable = Path(prepared[0]).name
    options = _reject_kcat_overrides(executable, prepared[1:])
    if _kcat_uses_schema_registry(options):
        connection = require_kcat_registry(executable, registry)
        return [prepared[0], "-r", connection.url, *prepared[1:]]
    return prepared


def prepare_kaskade_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Inject the private Kaskade INI file after the `admin`, `consumer`, or `producer` command."""
    if len(prepared) <= 1 or prepared[1] not in _KASKADE_COMMANDS:
        return prepared
    command = prepared[1]
    _reject_kaskade_overrides(command, prepared[2:])
    selected_config_path = configuration.kaskade_config
    if command in _KASKADE_REGISTRY_COMMANDS and _kaskade_uses_schema_registry(prepared[2:]):
        require_kaskade_registry(registry)
        selected_config_path = configuration.kaskade_registry_config
    return [
        prepared[0],
        command,
        "--config-file",
        str(selected_config_path),
        *prepared[2:],
    ]


def kaf_configuration_missing(name: str) -> str:
    """Explain why a session has no kaf configuration for kaf or kafui.

    The capability checks run first, so the only profile left without one has a
    password that kaf would read as a secret reference.
    """
    return (
        f"{name} cannot use this profile: kaf reads a password that starts with "
        "env:, cmd:, keyring:, or k8s-secret: as a secret reference"
    )


def prepare_kaf_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Select the private kaf configuration, which holds the profile's only cluster."""
    del registry
    _reject_kaf_overrides(prepared[1:])
    if configuration.kaf_config is None:
        raise AdapterError(kaf_configuration_missing("kaf"))
    return [prepared[0], "--config", str(configuration.kaf_config), *prepared[1:]]


def prepare_kafui_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Select the private kaf configuration, which kafui reads as its only cluster."""
    del registry
    _reject_option_overrides(_KAFUI_OPTIONS, prepared[1:])
    if configuration.kaf_config is None or configuration.kafui_home is None:
        raise AdapterError(kaf_configuration_missing("kafui"))
    return [prepared[0], "--config", str(configuration.kaf_config), *prepared[1:]]


def prepare_kcl_command(
    prepared: list[str],
    configuration: ClientConfiguration,
    registry: RegistryConnection | None,
) -> list[str]:
    """Check kcl's arguments; its environment selects the private configuration."""
    del registry
    _reject_kcl_overrides(prepared[1:])
    if configuration.kcl_config is None:
        raise AdapterError("kcl requires a private configuration file")
    return prepared


def prepare_kcat_environment(
    environment: MutableMapping[str, str], configuration: ClientConfiguration
) -> None:
    """Select the private librdkafka configuration through kcat's `KCAT_CONFIG`."""
    environment[KCAT_CONFIG_VARIABLE] = str(configuration.librdkafka_config)


def java_option_variables(configuration: ClientConfiguration) -> dict[str, str]:
    """Return the run-class JVM option variables the profile's Java OAuth login needs."""
    options = configuration.java_oauth_options
    if options is None:
        return {}
    return dict.fromkeys(_JAVA_OPTION_VARIABLES, options)


def prepare_java_environment(
    environment: MutableMapping[str, str], configuration: ClientConfiguration
) -> None:
    """Pass the OAuth JVM options to the Kafka and Schema Registry run-class scripts."""
    environment.update(java_option_variables(configuration))


def prepare_kaf_environment(
    environment: MutableMapping[str, str], configuration: ClientConfiguration
) -> None:
    """Strip kaf's own variables, which select another cluster or configuration."""
    del configuration
    _strip_prefixed(environment, KAF_ENVIRONMENT_PREFIX)


def kafui_environment(home: Path) -> dict[str, str]:
    """Return the variables that point kafui's own settings at its private home."""
    return {"HOME": str(home), "XDG_CONFIG_HOME": str(home / ".config")}


def prepare_kafui_environment(
    environment: MutableMapping[str, str], configuration: ClientConfiguration
) -> None:
    """Run kafui under its empty private home, so the user's kafui settings stay out."""
    if configuration.kafui_home is None:
        raise AdapterError(kaf_configuration_missing("kafui"))
    environment.update(kafui_environment(configuration.kafui_home))


def prepare_kcl_environment(
    environment: MutableMapping[str, str], configuration: ClientConfiguration
) -> None:
    """Strip kcl's own overrides and select the private configuration file."""
    if configuration.kcl_config is None:
        raise AdapterError("kcl requires a private configuration file")
    _strip_prefixed(environment, KCL_ENVIRONMENT_PREFIX)
    environment[KCL_CONFIG_PATH_VARIABLE] = str(configuration.kcl_config)


def require_registry_console_registry(
    name: str, registry: RegistryConnection | None
) -> RegistryConnection:
    """Require a Registry that Confluent's Java console serializers can map safely."""
    connection = _require_confluent_registry(name, registry)
    if connection.auth_type == "oauth" and connection.oauth is not None:
        if connection.oauth_logical_cluster is None:
            raise AdapterError(
                f"{name} Confluent Registry OAuth requires a logical cluster identifier"
            )
        if (
            connection.oauth.ca_certificates is not None
            and connection.oauth.ca_certificates != connection.ca_certificates
        ):
            raise AdapterError(
                f"{name} Confluent Registry OAuth uses one ssl.* trust configuration for "
                "Registry and token endpoint; independent CA bundles are not supported"
            )
    return connection


def require_kcat_registry(name: str, registry: RegistryConnection | None) -> RegistryConnection:
    """Require an unauthenticated Confluent-compatible Registry for kcat's `-r`."""
    connection = _require_confluent_registry(name, registry)
    if connection.auth_type != "none":
        raise AdapterError(
            f"{name} Registry decoding does not expose Kantrip's safe "
            f"'{connection.auth_type}' credential mapping"
        )
    return connection


def require_kaf_registry(registry: RegistryConnection) -> RegistryConnection:
    """Require a Registry that kaf's configuration, shared with kafui, can map."""
    return _require_kaf_family_registry("kaf", registry)


def require_kafui_registry(registry: RegistryConnection) -> RegistryConnection:
    """Require a Registry that kafui's Go client reaches with system trust and Basic at most."""
    return _require_kaf_family_registry("kafui", registry)


def _require_kaf_family_registry(name: str, registry: RegistryConnection) -> RegistryConnection:
    connection = _require_confluent_registry(name, registry)
    if connection.auth_type not in {"none", "basic"}:
        raise AdapterError(
            f"{name} does not support Registry authentication '{connection.auth_type}'"
        )
    if connection.ca_certificates is not None:
        raise AdapterError(
            f"{name} gets the Registry with system CA trust only; "
            "profiles with a custom Registry CA are not supported"
        )
    return connection


def require_kcl_registry(registry: RegistryConnection) -> RegistryConnection:
    """Require a Confluent-compatible Registry whose authentication kcl can map."""
    connection = _require_confluent_registry("kcl", registry)
    if connection.auth_type not in {"none", "basic", "token", "mtls"}:
        raise AdapterError(f"kcl does not support Registry authentication '{connection.auth_type}'")
    return connection


def require_kaskade_registry(registry: RegistryConnection | None) -> RegistryConnection:
    """Require a Registry whose authentication Kaskade's Registry clients can map safely."""
    connection = _require_registry("kaskade", registry)
    if connection.auth_type == "token":
        raise AdapterError(
            "kaskade Registry serializers and deserializers do not support fixed bearer tokens"
        )
    if connection.auth_type != "oauth" or connection.oauth is None:
        return connection
    if connection.provider == CONFLUENT_PROVIDER and connection.oauth_logical_cluster is None:
        raise AdapterError("kaskade Confluent Registry OAuth requires a logical cluster identifier")
    if (
        connection.provider == "apicurio"
        and connection.oauth.ca_certificates is not None
        and connection.oauth.ca_certificates != connection.ca_certificates
    ):
        raise AdapterError(
            "kaskade Apicurio OAuth uses apicurio.registry.tls.certificates for Registry "
            "and token endpoint; independent CA bundles are not supported"
        )
    return connection


def _reject_kaskade_overrides(command: str, arguments: Sequence[str]) -> None:
    for index, argument in enumerate(arguments):
        option, separator, inline_value = argument.partition("=")
        if argument.startswith("-b"):
            option = "-b"
        elif option in {"--kafka", "--registry"}:
            value = inline_value if separator else _next_argument(arguments, index)
            if _safe_kaskade_property(command, option, value):
                continue
        elif option not in _KASKADE_CONNECTION_OPTIONS:
            continue
        raise AdapterError(
            f"kaskade option '{option}' cannot override the selected Kantrip profile"
        )


def _next_argument(arguments: Sequence[str], index: int) -> str:
    return arguments[index + 1] if index + 1 < len(arguments) else ""


def _safe_kaskade_property(command: str, option: str, value: str) -> bool:
    if option == "--kafka":
        return _safe_runtime_kafka_property(value)
    name, separator, setting = value.partition("=")
    if name.startswith(("key.", "value.")):
        name = name.partition(".")[2]
    return (
        command == "producer"
        and bool(separator and setting)
        and name in _KASKADE_PRODUCER_REGISTRY_PROPERTIES
    )


def _strip_prefixed(environment: MutableMapping[str, str], prefix: str) -> None:
    for name in [name for name in environment if name.startswith(prefix)]:
        del environment[name]


def _reject_kaf_overrides(arguments: Sequence[str]) -> None:
    command = _reject_option_overrides(_KAF_OPTIONS, arguments)
    if command in _KAF_REJECTED_COMMANDS:
        raise AdapterError(
            f"{_KAF_REJECTED_COMMANDS[command]}; Kantrip selects the cluster for this session"
        )
    # Any `install` after `mcp` counts, even an option's value: a rejection beats a bypass.
    options = arguments[: arguments.index("--")] if "--" in arguments else arguments
    if command == _KAF_MCP_INSTALL[0] and _KAF_MCP_INSTALL[1] in options:
        raise AdapterError(
            "kaf mcp install would save this session's private configuration in another "
            "client's settings; run kaf mcp through kantrip exec instead"
        )


def _reject_option_overrides(options: _ClientOptions, arguments: Sequence[str]) -> str | None:
    """Reject profile-owned options and return the first command, if any."""
    command: str | None = None
    takes_value = False
    for argument in arguments:
        if argument == "--":
            break
        if takes_value:
            takes_value = False
            # An option-like value is checked anyway: a rejection beats a bypass.
            if not argument.startswith("-"):
                continue
        if argument.startswith("--"):
            name = argument.partition("=")[0]
            if name in options.connection:
                raise AdapterError(
                    f"{options.client} option '{name}' cannot override the selected Kantrip profile"
                )
            takes_value = "=" not in argument and name not in options.boolean_long
            continue
        if argument.startswith("-") and len(argument) > 1:
            takes_value = _short_group_takes_value(options, argument[1:])
            continue
        if command is None:
            command = argument
    return command


def _short_group_takes_value(options: _ClientOptions, group: str) -> bool:
    for index, option in enumerate(group):
        if option in options.connection_short:
            name = options.connection_short[option]
            raise AdapterError(
                f"{options.client} option '-{option}/{name}' cannot override "
                "the selected Kantrip profile"
            )
        if option not in options.boolean_short:
            # A value option consumes the rest of the group, or the next argument.
            return index == len(group) - 1
    return False


def _reject_kcl_overrides(arguments: Sequence[str]) -> None:
    command: str | None = None
    pending: str | None = None
    for argument in arguments:
        if argument == "--":
            break
        if pending == _KCL_CONFIG_OPTION:
            pending = None
            _check_kcl_config_option(argument)
            continue
        if pending is not None:
            pending = None
            # An option-like value is checked anyway: a rejection beats a bypass.
            if not argument.startswith("-"):
                continue
        if argument.startswith("--"):
            pending = _kcl_long_option(argument)
        elif argument.startswith("-") and len(argument) > 1:
            pending = _kcl_short_group(argument[1:])
        elif command is None:
            command = argument
    if command in _KCL_PROFILE_COMMANDS:
        raise AdapterError(
            f"kcl {command} commands cannot change or show the selected Kantrip profile; "
            "Kantrip selects the connection for this session"
        )


def _kcl_long_option(argument: str) -> str | None:
    """Check one long option and return what its separate value is, if it takes one."""
    name, separator, value = argument.partition("=")
    if name in _KCL_CONNECTION_OPTIONS:
        raise AdapterError(f"kcl option '{name}' cannot override the selected Kantrip profile")
    if name == _KCL_CONFIG_OPTION:
        if separator:
            _check_kcl_config_option(value)
            return None
        return _KCL_CONFIG_OPTION
    # Other options are taken as booleans, so a command name after them is still found.
    return name if not separator and name in _KCL_ROOT_VALUE_OPTIONS else None


def _kcl_short_group(group: str) -> str | None:
    """Check one short option group and return what its separate value is, if any."""
    for index, option in enumerate(group):
        if option in _KCL_CONNECTION_SHORT_OPTIONS:
            name = _KCL_CONNECTION_SHORT_OPTIONS[option]
            raise AdapterError(
                f"kcl option '-{option}/{name}' cannot override the selected Kantrip profile"
            )
        rest = group[index + 1 :]
        if option == _KCL_CONFIG_SHORT_OPTION:
            if not rest:
                return _KCL_CONFIG_OPTION
            _check_kcl_config_option(rest.removeprefix("="))
            return None
        if option not in _KCL_BOOLEAN_SHORT_OPTIONS:
            # A value option consumes the rest of the group, or the next argument.
            return None if rest else f"-{option}"
    return None


def _check_kcl_config_option(value: str) -> None:
    key = value.partition("=")[0]
    if key.lower().replace(".", "_") not in _KCL_SAFE_CONFIG_KEYS:
        raise AdapterError(f"kcl config key '{key}' cannot override the selected Kantrip profile")


def _safe_runtime_kafka_property(value: str) -> bool:
    name, separator, setting = value.partition("=")
    if not separator or not setting or name not in _SAFE_RUNTIME_KAFKA_PROPERTIES:
        return False
    return name != "broker.address.family" or setting in {"v4", "v6", "any"}


def _reject_kcat_overrides(
    executable: str, arguments: Sequence[str]
) -> tuple[tuple[str, str | None], ...]:
    options = _kcat_options(executable, arguments)
    for option, value in options:
        if option in _KCAT_CONNECTION_OPTIONS:
            raise AdapterError(
                f"{executable} option '{option}' cannot override the selected Kantrip profile"
            )
        if option == "-X" and (value is None or not _safe_runtime_kafka_property(value)):
            raise AdapterError(
                f"{executable} option '-X' cannot override the selected Kantrip profile"
            )
    return options


def _kcat_options(executable: str, arguments: Sequence[str]) -> tuple[tuple[str, str | None], ...]:
    """Parse short getopt clusters and consume option values before scanning again."""
    options: list[tuple[str, str | None]] = []
    index = 0
    while index < len(arguments):
        argument = arguments[index]
        if argument == "--":
            break
        if not argument.startswith("-") or argument == "-":
            index += 1
            continue
        if argument.startswith("--"):
            raise AdapterError(f"{executable} option '{argument}' is not supported by Kantrip")
        for position, letter in enumerate(argument[1:], start=2):
            option = f"-{letter}"
            if letter in _KCAT_FLAG_OPTIONS:
                options.append((option, None))
                continue
            if letter not in _KCAT_VALUE_OPTIONS:
                raise AdapterError(f"{executable} option '{option}' is not supported by Kantrip")
            value = argument[position:]
            if not value:
                index += 1
                if index >= len(arguments):
                    raise AdapterError(f"{executable} option '{option}' requires a value")
                value = arguments[index]
            options.append((option, value))
            break
        index += 1
    return tuple(options)


def _kcat_uses_schema_registry(options: Sequence[tuple[str, str | None]]) -> bool:
    return any(
        option == "-s" and value is not None and value.lower() in {"avro", "key=avro", "value=avro"}
        for option, value in options
    )


def _kaskade_uses_schema_registry(arguments: Sequence[str]) -> bool:
    return any(
        value.lower() == "registry"
        for option in ("-k", "--key", "-v", "--value")
        for value in _option_values(arguments, option)
    )


def _option_values(arguments: Sequence[str], option: str) -> tuple[str, ...]:
    values: list[str] = []
    for index, argument in enumerate(arguments):
        if argument == option and index + 1 < len(arguments):
            values.append(arguments[index + 1])
        elif argument.startswith(f"{option}="):
            values.append(argument[len(option) + 1 :])
        elif len(option) == 2 and argument.startswith(option) and argument != option:
            values.append(argument[len(option) :])
    return tuple(values)


def _require_registry(name: str, registry: RegistryConnection | None) -> RegistryConnection:
    if registry is None:
        raise AdapterError(f"{name} requires a registry section in the selected Kantrip profile")
    return registry


def _require_confluent_registry(
    name: str, registry: RegistryConnection | None
) -> RegistryConnection:
    connection = _require_registry(name, registry)
    if connection.provider != CONFLUENT_PROVIDER:
        raise AdapterError(
            f"{name} supports only Confluent-compatible registry profiles; configure "
            "Apicurio's ccompat endpoint with provider confluent"
        )
    return connection


def _reject_java_overrides(
    executable: str,
    arguments: Sequence[str],
    command: JavaCommand,
) -> None:
    connection_options = command.connection_options
    for index, argument in enumerate(arguments):
        for option in connection_options:
            if argument == option or argument.startswith(f"{option}="):
                raise AdapterError(
                    f"{executable} option '{option}' cannot override the selected Kantrip profile"
                )
        matching = next(
            (
                option
                for option in _KAFKA_CLIENT_PROPERTY_OPTIONS | _KAFKA_FORMAT_PROPERTY_OPTIONS
                if argument == option or argument.startswith(f"{option}=")
            ),
            None,
        )
        if matching is None:
            continue
        value = (
            arguments[index + 1]
            if argument == matching and index + 1 < len(arguments)
            else argument[len(matching) + 1 :] if argument.startswith(f"{matching}=") else ""
        )
        name, separator, setting = value.partition("=")
        name = name.strip()
        if not separator or not name or not setting:
            raise AdapterError(f"{executable} option '{matching}' requires name=value")
        if matching in _KAFKA_CLIENT_PROPERTY_OPTIONS:
            safe_group = matching in command.group_id_property_options and name == "group.id"
            if not safe_group:
                raise AdapterError(
                    f"{executable} option '{matching}' cannot override the selected Kantrip profile"
                )
        elif _profile_owned_property(name):
            raise AdapterError(
                f"{executable} property '{name}' cannot override the selected Kantrip profile"
            )


def _profile_owned_property(name: str) -> bool:
    return name in _PROFILE_PROPERTY_NAMES or name.startswith(_PROFILE_PROPERTY_PREFIXES)


__all__ = [
    "JAVA_COMMANDS",
    "KAFKA_ACLS_EXECUTABLES",
    "KAFKA_BROKER_API_VERSIONS_EXECUTABLES",
    "KAFKA_CONFIGS_EXECUTABLES",
    "KAFKA_CONSOLE_CONSUMER_EXECUTABLES",
    "KAFKA_CONSOLE_PRODUCER_EXECUTABLES",
    "KAFKA_CONSUMER_GROUPS_EXECUTABLES",
    "KAFKA_EXECUTABLES",
    "KAFKA_TOPICS_EXECUTABLES",
    "KAFUI_EXECUTABLES",
    "KAFUI_UMASK",
    "KAF_ENVIRONMENT_PREFIX",
    "KASKADE_EXECUTABLES",
    "KCAT_CONFIG_VARIABLE",
    "KCAT_EXECUTABLES",
    "KCAT_SCHEMA_REGISTRY_SIGNAL",
    "KCL_CONFIG_PATH_VARIABLE",
    "KCL_ENVIRONMENT_PREFIX",
    "KCL_EXECUTABLES",
    "SCHEMA_REGISTRY_CONSUMER_EXECUTABLES",
    "SCHEMA_REGISTRY_EXECUTABLES",
    "SCHEMA_REGISTRY_PRODUCER_EXECUTABLES",
    "AdapterError",
    "ClientConfiguration",
    "JavaCommand",
    "RegistryConsoleOptions",
    "check_java_arguments",
    "check_kafui_arguments",
    "check_kaskade_arguments",
    "check_kcat_arguments",
    "check_kcl_arguments",
    "java_option_variables",
    "kaf_configuration_missing",
    "kafui_environment",
    "prepare_java_command",
    "prepare_java_environment",
    "prepare_kaf_environment",
    "prepare_kafui_command",
    "prepare_kafui_environment",
    "prepare_kaskade_command",
    "prepare_kcat_command",
    "prepare_kcat_environment",
    "prepare_kcl_command",
    "prepare_kcl_environment",
    "require_kaf_registry",
    "require_kafui_registry",
    "require_kaskade_registry",
    "require_kcat_registry",
    "require_kcl_registry",
    "require_registry_console_registry",
]
