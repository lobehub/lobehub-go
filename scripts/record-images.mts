/**
 * Records what LobeHub's server makes of images over the inline limits: the
 * format, the size and the color in the middle of each quarter.
 *
 *   tsx scripts/record-images.mts <lobehub checkout> > images.jsonl
 */
import { createRequire } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const [root] = process.argv.slice(2);
const sharp = createRequire(path.resolve(root, 'package.json'))('sharp');
const { sharpInlineImageNormalizer } = await import(
  pathToFileURL(path.resolve(root, 'apps/server/src/modules/ModelRuntime/inlineImageNormalizer.ts')).href
);

/** Red, green, blue and white quarters, so that a turn shows. */
const quarters = (width: number, height: number, alpha = 255) => {
  const data = Buffer.alloc(width * height * 4);
  const colors = [[220, 30, 30], [30, 200, 40], [40, 40, 210], [250, 250, 250]];
  for (let y = 0; y < height; y++)
    for (let x = 0; x < width; x++)
      data.set([...colors[(y * 2 >= height ? 2 : 0) + (x * 2 >= width ? 1 : 0)], y * 2 >= height ? alpha : 255], (y * width + x) * 4);
  return sharp(data, { raw: { channels: 4, height, width } });
};
/** Something that does not compress well. */
const noise = (width: number, height: number) => {
  let seed = 7;
  const data = Buffer.alloc(width * height * 3);
  for (let i = 0; i < data.length; i++) data[i] = (seed = (seed * 48_271) % 2_147_483_647) & 127;
  return sharp(data, { raw: { channels: 3, height, width } });
};
const describe = async (base64: string) => {
  const { data, info } = await sharp(Buffer.from(base64, 'base64')).ensureAlpha().raw().toBuffer({ resolveWithObject: true });
  const at = (x: number, y: number) => [...data.subarray((Math.floor(info.height * y) * info.width + Math.floor(info.width * x)) * 4).subarray(0, 4)];
  return { colors: [at(0.25, 0.25), at(0.75, 0.25), at(0.25, 0.75), at(0.75, 0.75)], height: info.height, width: info.width };
};
const record = async (name: string, mime: string, source: Buffer, maxLongEdge: number, maxBase64Bytes = 1e9, quiet = false) => {
  const image = { base64: source.toString('base64'), mimeType: mime };
  const out = await sharpInlineImageNormalizer(image, { maxBase64Bytes, maxLongEdge });
  const same = out.base64 === image.base64;
  if (!quiet) process.stdout.write(`${JSON.stringify({ kind: 'image', maxBase64Bytes, maxLongEdge, mime, name, out: { mime: out.mimeType, same, ...(await describe(out.base64)) }, source: image.base64 })}\n`);
  return out.base64.length;
};

for (const [width, height] of [[300, 200], [200, 300], [333, 100], [999, 3], [101, 77], [100, 60]])
  await record(`${width}x${height}`, 'image/png', await quarters(width, height).png().toBuffer(), 100);
for (let orientation = 1; orientation <= 8; orientation++) {
  const source = quarters(300, 200).withMetadata({ orientation });
  await record(`jpeg turned ${orientation}`, 'image/jpeg', await source.clone().jpeg().toBuffer(), 100);
}
for (const format of ['png', 'webp', 'tiff'] as const) {
  const source = quarters(300, 200).withMetadata({ orientation: 6 }).toFormat(format, format === 'tiff' ? { compression: 'lzw' } : {});
  await record(`${format} turned 6`, `image/${format}`, await source.toBuffer(), 100);
}
await record('jpeg called png', 'image/png', await quarters(300, 200).jpeg().toBuffer(), 100);
await record('gif', 'image/gif', await quarters(300, 200).gif().toBuffer(), 100);
await record('lossless webp', 'image/webp', await quarters(300, 200).webp({ lossless: true }).toBuffer(), 100);
await record('clear png', 'image/png', await quarters(300, 200, 0).png().toBuffer(), 100);
await record('half clear png', 'image/png', await quarters(300, 200, 128).png().toBuffer(), 100);
await record('half clear webp', 'image/webp', await quarters(300, 200, 128).webp().toBuffer(), 100);
await record('half clear png called jpeg', 'image/jpeg', await quarters(300, 200, 128).png().toBuffer(), 100);
const frames = await Promise.all([0, 1].map((i) => (i ? noise(300, 200).blur(9).png() : quarters(300, 200).png()).toBuffer()));
for (const format of ['webp', 'gif'] as const)
  await record(`moving ${format}`, `image/${format}`, await sharp(frames, { join: { animated: true } })[format]().toBuffer(), 100);
const clear = await Promise.all([0, 1].map((i) => quarters(300, 200, i ? 255 : 128).png().toBuffer()));
await record('moving half clear webp', 'image/webp', await sharp(clear, { join: { animated: true } }).webp().toBuffer(), 100);

// Each limit lies between two steps of the ladder.
const loud = await noise(150, 100).jpeg({ quality: 95 }).toBuffer();
const sizes = [await record('ladder', 'image/jpeg', loud, 100)];
for (let step = 0; step < 6; step++) {
  // The next smaller result is found by allowing one byte less.
  const size = await record('', 'image/jpeg', loud, 100, sizes.at(-1)! - 1, true);
  if (size >= sizes.at(-1)!) break;
  sizes.push(size);
}
for (let step = 1; step < sizes.length; step++)
  await record(`step ${step}`, 'image/jpeg', loud, 100, Math.floor((sizes[step - 1] + sizes[step]) / 2));
await record('no step is enough', 'image/jpeg', loud, 100, 10);
await record('small enough edge, too many bytes', 'image/png', await noise(50, 30).png().toBuffer(), 100, 2500);
