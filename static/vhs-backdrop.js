// Static, seeded analogue interference shared by folders and watchlist cards.
window.drawVhsBackdrop = function(backdrop, img, canvas) {
  if (!img.complete || !img.naturalWidth) return;
  const ratio = Math.min(window.devicePixelRatio || 1, 2);
  // Layout dimensions are unscaled. getBoundingClientRect includes the
  // app's UI transform, which would shrink the canvas a second time.
  const cssWidth = backdrop.clientWidth;
  const cssHeight = backdrop.clientHeight;
  const width = Math.round(cssWidth * ratio);
  const height = Math.round(cssHeight * ratio);
  if (!width || !height) return;
  canvas.width = width;
  canvas.height = height;
  canvas.style.width = '100%';
  canvas.style.height = '100%';
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const sample = document.createElement('canvas');
  sample.width = width;
  sample.height = height;
  const base = sample.getContext('2d');
  if (!base) return;
  const scale = Math.max(width / img.naturalWidth, height / img.naturalHeight);
  base.fillStyle = '#020708';
  base.fillRect(0, 0, width, height);
  base.drawImage(img, (width - img.naturalWidth * scale) / 2,
    (height - img.naturalHeight * scale) / 2,
    img.naturalWidth * scale, img.naturalHeight * scale);
  ctx.drawImage(sample, 0, 0);
  let seed = 2166136261;
  for (const char of img.getAttribute('src') || '') seed = Math.imul(seed ^ char.charCodeAt(0), 16777619);
  const random = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 4294967296;
  };
  const accent = getComputedStyle(backdrop).getPropertyValue('--accent').trim() || '#00a6a6';
  const isSeries = backdrop.classList.contains('is-series') || backdrop.classList.contains('is-vice');
  // Analogue tape wear on the background only; foreground portraits and logos stay sharp.
  ctx.clearRect(0, 0, width, height);
  ctx.filter = `blur(${(isSeries ? 2 : 3) * ratio}px) saturate(.7) contrast(.82) brightness(${isSeries ? 1.03 : .78})`;
  ctx.drawImage(sample, 0, 0);
  ctx.globalAlpha = .16;
  ctx.drawImage(sample, 3 * ratio, 0);
  ctx.drawImage(sample, -3 * ratio, 0);
  ctx.filter = 'none';
  ctx.globalAlpha = 1;
  ctx.fillStyle = 'rgba(235,224,205,.06)';
  ctx.fillRect(0, 0, width, height);
  ctx.fillStyle = accent;
  ctx.globalAlpha = isSeries ? .045 : .025;
  ctx.fillRect(0, 0, width, height);
  // Fine static scanlines, drawn after softening so the raster stays crisp.
  ctx.fillStyle = '#000';
  ctx.globalAlpha = .18;
  const scanlineStep = Math.max(3, Math.round(4 * ratio));
  const scanlineHeight = Math.max(1, Math.round(ratio));
  for (let y = 0; y < height; y += scanlineStep) {
    ctx.fillRect(0, y, width, scanlineHeight);
  }
  ctx.globalAlpha = 1;
  // Soft tracking bands and fine grain are seeded, with no animation.
  for (let i = 0; i < 7; i++) {
    ctx.fillStyle = i % 2 ? '#fff' : '#000';
    ctx.globalAlpha = .045;
    ctx.fillRect(0, Math.floor(random() * height), width, (2 + random() * 5) * ratio);
  }
  for (let i = 0; i < width * height / 18; i++) {
    ctx.fillStyle = random() > .5 ? '#fff' : '#000';
    ctx.globalAlpha = .11;
    ctx.fillRect(Math.floor(random() * width), Math.floor(random() * height), ratio, ratio);
  }
  ctx.globalAlpha = 1;
  backdrop.classList.add('is-vhs');
};
