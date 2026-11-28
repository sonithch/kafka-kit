/**
 * Thrown by ensureTopics() and consume() when topics are missing and the
 * setup cannot create them (`capabilities.canCreateTopics: false`, e.g.
 * Azure Event Hubs). Lists every missing topic, so one run shows all of them.
 */
export class MissingTopicsError extends Error {
  constructor(
    /** Every topic that does not exist. */
    public readonly topics: readonly string[],
    /** Name of the preset that cannot create topics. */
    public readonly preset: string
  ) {
    super(
      `kafka-kit: topics ${topics.join(", ")} do not exist and preset '${preset}' cannot create topics; ` +
        "create them with your provider's tools (portal, CLI, IaC) first"
    );
    this.name = "MissingTopicsError";
  }
}
