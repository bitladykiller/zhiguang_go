self.onmessage = async (event: MessageEvent<{ file: File; partSize: number }>) => {
  try {
    const { file, partSize } = event.data;
    const checksums: string[] = [];
    for (let offset = 0; offset < file.size; offset += partSize) {
      const bytes = await file.slice(offset, offset + partSize).arrayBuffer();
      const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
      checksums.push(btoa(String.fromCharCode(...digest)));
    }
    self.postMessage({ checksums });
  } catch {
    self.postMessage({ error: "无法计算视频分片校验值，请使用 HTTPS 或本机地址访问。" });
  }
};
