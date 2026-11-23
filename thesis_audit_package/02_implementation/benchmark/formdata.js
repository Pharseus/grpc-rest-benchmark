/*
 * High-performance binary FormData builder for Grafana k6.
 * Uses Uint8Array typed array concatenation instead of boxed JS arrays
 * to avoid call-stack limits and minimize client-side CPU/memory overhead.
 */

const encoder = {
  encode(str) {
    const out = new Uint8Array(str.length);
    for (let i = 0; i < str.length; i++) {
      out[i] = str.charCodeAt(i) & 0xff;
    }
    return out;
  },
};

export class FormData {
  constructor() {
    this.boundary = '------k6FormDataBoundary' + Math.random().toString(36).substring(2);
    this.parts = [];
  }

  append(fieldName, fileObj) {
    this.parts.push({ field: fieldName, file: fileObj });
  }

  body() {
    const chunks = [];
    let totalLength = 0;

    const boundaryPrefix = encoder.encode('--' + this.boundary + '\r\n');
    const crlf = encoder.encode('\r\n');
    const boundaryFooter = encoder.encode('--' + this.boundary + '--\r\n');

    for (let i = 0; i < this.parts.length; i++) {
      const p = this.parts[i];
      const filename = p.file.filename ? p.file.filename.replace(/"/g, '%22') : 'blob';
      const contentType = p.file.content_type || 'application/octet-stream';
      const headerStr =
        `Content-Disposition: form-data; name="${p.field}"; filename="${filename}"\r\n` +
        `Content-Type: ${contentType}\r\n\r\n`;
      const headerBytes = encoder.encode(headerStr);

      let dataBytes;
      if (p.file.data instanceof Uint8Array) {
        dataBytes = p.file.data;
      } else if (p.file.data instanceof ArrayBuffer) {
        dataBytes = new Uint8Array(p.file.data);
      } else if (typeof p.file.data === 'string') {
        dataBytes = encoder.encode(p.file.data);
      } else {
        dataBytes = new Uint8Array(p.file.data);
      }

      chunks.push(boundaryPrefix, headerBytes, dataBytes, crlf);
      totalLength += boundaryPrefix.byteLength + headerBytes.byteLength + dataBytes.byteLength + crlf.byteLength;
    }

    chunks.push(boundaryFooter);
    totalLength += boundaryFooter.byteLength;

    const merged = new Uint8Array(totalLength);
    let offset = 0;
    for (let i = 0; i < chunks.length; i++) {
      merged.set(chunks[i], offset);
      offset += chunks[i].byteLength;
    }

    return merged.buffer;
  }
}
