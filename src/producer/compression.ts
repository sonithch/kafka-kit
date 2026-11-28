import kafkajs, { CompressionTypes } from "kafkajs";
import SnappyCodec from "kafkajs-snappy";

// kafkajs's CJS->ESM interop doesn't statically detect CompressionCodecs as
// a named export (only some of its module.exports keys are detected), so
// it's pulled off the default/namespace export instead.
const { CompressionCodecs } = kafkajs;

type CompressibleType = Exclude<CompressionTypes, CompressionTypes.None>;

// Register Snappy globally so `defaultCompression: CompressionTypes.Snappy`
// works without setup (the default is no compression). GZIP is built into
// kafkajs; others can be added via registerCompressionCodec.
CompressionCodecs[CompressionTypes.Snappy] = SnappyCodec;

export { CompressionTypes };

/**
 * Register an additional kafkajs compression codec, e.g. LZ4 via the
 * `kafkajs-lz4` package: `registerCompressionCodec(CompressionTypes.LZ4, new LZ4().codec)`.
 * Snappy is already registered; GZIP is built into kafkajs.
 */
export function registerCompressionCodec(type: CompressibleType, codec: () => unknown): void {
  CompressionCodecs[type] = codec;
}
