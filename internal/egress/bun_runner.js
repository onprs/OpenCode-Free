// 每进程只转发一个请求；stdin 的首行是 JSON 元数据，余下部分是原始请求体。
async function readRequest() {
  const chunks = [];
  for await (const chunk of Bun.stdin.stream()) chunks.push(Buffer.from(chunk));
  const input = Buffer.concat(chunks);
  const separator = input.indexOf(10);
  if (separator < 0) throw new Error("缺失上游请求元数据");
  const metadata = JSON.parse(input.subarray(0, separator).toString("utf8"));
  return { metadata, body: input.subarray(separator + 1) };
}

async function writeChunk(chunk) {
  if (chunk.length === 0) return;
  await new Promise((resolve, reject) => {
    process.stdout.write(chunk, (error) => error ? reject(error) : resolve());
  });
}

async function forward() {
  const { metadata, body } = await readRequest();
  const options = {
    method: metadata.method,
    headers: metadata.headers,
    redirect: "manual",
  };
  if (metadata.proxy !== "") options.proxy = metadata.proxy;
  if (body.length > 0) options.body = body;

  const response = await fetch(metadata.url, options);
  const headers = {};
  response.headers.forEach((value, key) => {
    headers[key] = value;
  });
  // Bun fetch 自动解压正文；这些上游头部不再描述输出的字节流。
  delete headers["content-encoding"];
  delete headers["content-length"];
  delete headers["transfer-encoding"];
  delete headers["connection"];
  delete headers["keep-alive"];
  delete headers["upgrade"];
  delete headers["trailer"];

  const preamble = JSON.stringify({
    status: response.status,
    statusText: response.statusText,
    headers,
  });
  await writeChunk(Buffer.from(preamble + "\n", "utf8"));
  if (!response.body) return;

  const reader = response.body.getReader();
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    if (value) await writeChunk(Buffer.from(value.buffer, value.byteOffset, value.byteLength));
  }
}

forward().catch((error) => {
  console.error(error instanceof Error ? error.stack : String(error));
  process.exit(1);
});
