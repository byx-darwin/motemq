// Runs inside Chromium with its native WebSocket implementation.
module.exports = ({ url, password }) => new Promise((resolve, reject) => {
  const socket = new WebSocket(url, "mqtt");
  socket.binaryType = "arraybuffer";
  const timer = setTimeout(() => {
    socket.close();
    reject(new Error("Browser MQTT round trip timed out at step " + step));
  }, 4000);
  const field = text => {
    const bytes = new TextEncoder().encode(text);
    return [bytes.length >> 8, bytes.length & 255, ...bytes];
  };
  const send = (kind, body) => socket.send(new Uint8Array([kind, body.length, ...body]));
  const topic = field("local/browser");
  // Use separate numbers for the two directions. The second PUBLISH omits the topic.
  const identifier = [0x0b, 0x80, 1]; // 128, encoded as a variable byte integer
  const metadata = [0x26, ...field("tag"), ...field("温度"), 0x26, ...field("tag"), ...field("℃")];
  const reply = field("local/browser/reply");
  const correlation = [0x09, 0, 3, 0xff, 0, 128];
  const request = [0x08, ...reply, ...metadata, ...correlation, 0x01, 0, 0x03, ...field("application/octet-stream")];
  const response = [...correlation, 0x03, ...field("text/plain"), 0x01, 1];
  const publication = (name, alias, ids = [], properties = request, payload = [0, 128, 255]) =>
    [...name, 3 + ids.length + properties.length, 0x23, 0, alias, ...ids, ...properties, ...payload];
  const answer = (alias, ids = []) =>
    publication(reply, alias, ids, response, new TextEncoder().encode("21℃"));
  let step = 0;
  socket.onopen = () => send(16, [...field("MQTT"), 5, 194, 0, 30, 3, 0x22, 0, 1,
    ...field(""), ...field("local"), ...field(password)]);
  socket.onmessage = event => {
    const frame = new Uint8Array(event.data);
    const [kind, size] = frame;
    const body = frame.subarray(2);
    if (socket.protocol !== "mqtt" || size !== body.length) return reject(new Error("Invalid MQTT framing"));
    if (step === 0 && kind === 32 && body[1] === 0) {
      const heartbeat = body.indexOf(0x13, 3);
      if (heartbeat < 3 || body[heartbeat + 1] !== 0 || body[heartbeat + 2] !== 45) {
        return reject(new Error("Incorrect Server Keep Alive"));
      }
      const i = body.indexOf(0x12, 3);
      if (body[0] !== 0 || i < 3 || body[i + 1] !== 0 || body[i + 2] !== 23 ||
          !/^[a-zA-Z0-9]{23}$/.test(new TextDecoder().decode(body.subarray(i + 3, i + 26)))) {
        return reject(new Error("Missing or invalid assigned client ID"));
      }
      step++;
      send(130, [0, 1, identifier.length, ...identifier, ...topic, 0, ...reply, 0]);
    } else if (step === 1 && kind === 144 && body.join() === "0,1,0,0,0") {
      step++;
      send(48, publication(topic, 7));
    } else if (step === 2 && kind === 48 && body.join() === publication(topic, 1, identifier).join()) {
      step++;
      send(48, publication(field(""), 7));
    } else if (step === 3 && kind === 48 && body.join() === publication(field(""), 1, identifier).join()) {
      step++;
      send(48, answer(7));
    } else if (step === 4 && kind === 48 && body.join() === answer(1, identifier).join()) {
      step++;
      send(224, []);
    } else {
      reject(new Error("Unexpected MQTT packet at step " + step));
    }
  };
  socket.onclose = () => {
    clearTimeout(timer);
    if (step === 5) resolve();
    else reject(new Error("WebSocket closed before MQTT round trip at step " + step));
  };
});
