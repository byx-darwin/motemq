import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";

export const formats = ["UTF-8", "JSON", "HEX", "Base64"] as const;
export type Format = typeof formats[number];

function unbase64(value: string) {
  return Uint8Array.from(atob(value), c => c.charCodeAt(0));
}

export function encodePayload(value: string, format: Format, allowEmpty = false) {
  if (allowEmpty && !value) return "";
  if (format === "JSON") {
    try { JSON.parse(value); } catch { throw new Error("JSON 格式无效，请检查括号、引号和逗号。"); }
  }
  let bytes: Uint8Array;
  if (format === "HEX") {
    const hex = value.replace(/\s/g, "");
    if (!/^([0-9a-fA-F]{2})+$/.test(hex)) throw new Error("HEX 每字节需要两位十六进制数字。");
    bytes = Uint8Array.from(hex.match(/../g)!, pair => parseInt(pair, 16));
  } else if (format === "Base64") {
    try { bytes = unbase64(value); } catch { throw new Error("Base64 编码无效。"); }
  } else {
    bytes = new TextEncoder().encode(value);
  }
  if (!bytes.length && !allowEmpty) throw new Error("正文不能为空。清除保留消息请使用删除操作。");
  if (bytes.length > 65536) throw new Error("正文超过 MQTT 报文上限。");
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}

// Validate first, then format the original tokens to avoid rounding large device IDs.
function jsonView(text: string): ReactNode {
  try { JSON.parse(text); } catch { return <p role="alert">正文不是有效的 JSON，可切换到其他格式。</p>; }
  const tokens = text.match(/"(?:\\.|[^"\\])*"|[^\s"[\]{},:]+|[[\]{},:]/g) ?? [];
  if (tokens.length > 4000) return <><small>内容较长，显示原始 JSON。</small><pre>{text}</pre></>;
  let index = 0;
  function node(depth: number, key?: string): ReactNode {
    if (depth > 40) throw new Error("too deep");
    const pos = index;
    const token = tokens[index++];
    const label = key && <><span className="json-key">{key}</span>{": "}</>;
    if (token === "{" || token === "[") {
      const end = token === "{" ? "}" : "]";
      const items = [];
      while (index < tokens.length && tokens[index] !== end) {
        const name = token === "{" ? tokens[index++] : undefined;
        if (name) index++;
        items.push(node(depth + 1, name));
      }
      index++;
      const comma = tokens[index] === "," ? tokens[index++] : "";
      return <details key={pos} open={depth < 3}>
        <summary>{label}{token}<span className="json-fold">…{end}{comma}</span></summary>
        <div>{items}</div>{end}{comma}
      </details>;
    }
    return <div key={pos}>{label}<span className={token.startsWith('"') ? "json-text" : "json-value"}>{token}</span>
      {tokens[index] === "," ? tokens[index++] : ""}</div>;
  }
  try { return <div className="json-tree">{node(0)}</div>; } catch { return <pre>{text}</pre>; }
}

function Protobuf({ bytes }: { bytes: Uint8Array }) {
  const [schema, setSchema] = useState("");
  const [name, setName] = useState("");
  const [output, setOutput] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const cleanup = useRef<() => void>(() => {});
  useEffect(() => () => cleanup.current(), []);
  function reset() {
    cleanup.current();
    setBusy(false);
    setError("");
    setOutput("");
  }
  function decode() {
    reset();
    const worker = new Worker(new URL("./protobuf.worker.ts", import.meta.url), { type: "module" });
    setBusy(true);
    const timeout = window.setTimeout(() => { reset(); setError("解析超时，请简化协议定义。"); }, 4000);
    cleanup.current = () => { window.clearTimeout(timeout); worker.terminate(); };
    worker.onmessage = ({ data }) => {
      reset();
      if (data.error) setError(data.error);
      else setOutput(data.output);
    };
    worker.onerror = () => { reset(); setError("本地解码器不可用。"); };
    worker.postMessage({ schema, name: name.trim(), bytes });
  }
  return <div className="proto-input">
    <label>消息类型<input value={name} placeholder="如 sensor.Reading" onChange={e => { reset(); setName(e.target.value); }} /></label>
    <label>协议定义<textarea value={schema} maxLength={65536} rows={5} placeholder="粘贴完整的 .proto 定义" spellCheck={false}
      onChange={e => { reset(); setSchema(e.target.value); }} /></label>
    <input aria-label="选择本地协议文件" type="file" accept=".proto" onChange={async e => {
      const file = e.target.files?.[0];
      if (!file) return;
      reset();
      setSchema("");
      if (file.size > 65536) return setError("请选择 64 KiB 以内的文件。");
      try { setSchema(await file.text()); } catch { setError("无法读取所选文件。"); }
    }} />
    <small>仅在本机解析单个文件，未在协议中声明的字段会被忽略。</small>
    <button className="sub-primary" disabled={!schema.trim() || !name.trim() || busy} onClick={decode}>{busy ? "解析中…" : "解析"}</button>
    {error && <p role="alert">{error}</p>}
    {output && <pre>{output}</pre>}
  </div>;
}

export function Payload({ base64 }: { base64: string }) {
  const bytes = useMemo(() => unbase64(base64), [base64]);
  const text = useMemo(() => {
    try { return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes); } catch { return null; }
  }, [bytes]);
  // Some binary packets decode as UTF-8 but contain invisible control bytes.
  const [mode, setMode] = useState<Format | "Protobuf">(
    text === null || /[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/.test(text) ? "HEX" : "UTF-8",
  );
  return <div className="message-payload">
    <div className="format-tabs" role="group" aria-label="正文解析格式">
      {([...formats, "Protobuf"] as const).map(option =>
        <button key={option} aria-pressed={mode === option} onClick={() => setMode(option)}>{option}</button>)}
    </div>
    {mode === "Protobuf" ? <Protobuf bytes={bytes} />
      : mode === "Base64" ? <pre>{base64}</pre>
      : mode === "HEX" ? <pre>{Array.from(bytes, n => n.toString(16).padStart(2, "0")).join(" ").toUpperCase()}</pre>
      : text === null ? <p role="alert">正文包含无效的 UTF-8 字节，请切换到 HEX 或 Base64。</p>
      : mode === "JSON" ? jsonView(text) : <pre>{text}</pre>}
  </div>;
}
