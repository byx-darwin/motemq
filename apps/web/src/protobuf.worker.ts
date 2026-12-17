// Decode a single, self-contained schema locally. Never resolve imports or fetch schema files.
import { parse } from "protobufjs";

self.onmessage = ({ data }: MessageEvent<{ schema: string; name: string; bytes: Uint8Array }>) => {
  try {
    const { root, imports, weakImports } = parse(data.schema, { keepCase: true });
    if (imports?.length || weakImports?.length) {
      self.postMessage({ error: "请将依赖的类型定义合并到同一个文件，移除 import。" });
      return;
    }
    const type = root.resolveAll().lookupType(data.name);
    const decoded = type.decode(data.bytes);
    const value = type.toObject(decoded, { longs: String, bytes: String, enums: String, json: true });
    const output = JSON.stringify(value, null, 2);
    self.postMessage(output.length > 1024 * 1024 ? { error: "解析结果超过 1 MiB。" } : { output });
  } catch {
    self.postMessage({ error: "解码失败，请核对协议定义、消息类型和原始字节。" });
  }
};
