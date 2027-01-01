// Drawing the whole sky on a flat page.
const R = Math.PI / 180;

// hammer puts a place on the sky on the page. Like star charts it shows the
// sky from inside, so right ascension grows to the left. x runs from -2.83 to
// 2.83 and y from -1.42 to 1.42.
export function hammer(ra, dec) {
  let l = ((ra % 360) + 540) % 360 - 180;
  if (l === -180) l = 180;
  const a = -l * R / 2, b = dec * R;
  const k = Math.sqrt(1 + Math.cos(b) * Math.cos(a));
  return [2 * Math.SQRT2 * Math.cos(b) * Math.sin(a) / k, Math.SQRT2 * Math.sin(b) / k];
}

// circle gives points at the same distance from a place, all in degrees.
export function circle(ra, dec, radius, steps = 90) {
  const d = dec * R, r = radius * R, out = [];
  for (let i = 0; i <= steps; i++) {
    const t = 2 * Math.PI * i / steps;
    const de = Math.asin(Math.max(-1, Math.min(1, Math.sin(d) * Math.cos(r) + Math.cos(d) * Math.sin(r) * Math.cos(t))));
    const l = Math.atan2(Math.sin(t) * Math.sin(r) * Math.cos(d), Math.cos(r) - Math.sin(d) * Math.sin(de));
    out.push([(((ra + l / R) % 360) + 360) % 360, de / R]);
  }
  return out;
}

// galacticPlane is the circle 90 degrees from the north pole of the galaxy, as
// the Hipparcos catalogue gives it (ESA SP-1200, volume 1, section 1.5.3).
export const galacticPlane = () => circle(192.85948, 27.12825, 90, 180);

// splitPath cuts a line where it leaves the page on one side and comes back
// on the other.
export function splitPath(pts) {
  const out = [[]];
  for (const p of pts) {
    const last = out.at(-1).at(-1);
    if (last && Math.abs(p[0] - last[0]) > 1.4) out.push([]);
    out.at(-1).push(p);
  }
  return out.filter((l) => l.length > 1);
}
