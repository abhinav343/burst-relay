// Package sky does the small amount of astronomy the filters need: how far
// apart two positions are, how high a position is above someone's horizon, and
// whether it is dark there. It is good to a few hundredths of a degree, which
// is far better than the size of a burst's error circle.
package sky

import (
	"math"
	"time"
)

const rad = math.Pi / 180

// Separation is the angle in degrees between two positions in degrees.
func Separation(ra1, dec1, ra2, dec2 float64) float64 {
	sd := math.Sin((dec2 - dec1) * rad / 2)
	sr := math.Sin((ra2 - ra1) * rad / 2)
	h := sd*sd + math.Cos(dec1*rad)*math.Cos(dec2*rad)*sr*sr
	return 2 * math.Asin(math.Min(1, math.Sqrt(h))) / rad
}

// days since noon on 1 January 2000
func days(t time.Time) float64 { return float64(t.UnixMilli())/86400e3 - 10957.5 }

// siderealDeg is the angle the Earth has turned, seen from Greenwich.
func siderealDeg(d float64) float64 {
	return math.Mod(280.46061837+360.98564736629*d, 360)
}

// precess moves a J2000 position to where it is at time d. The Earth's axis
// drifts about a third of a degree in 25 years.
func precess(ra, dec, d float64) (float64, float64) {
	T := d / 36525
	zeta := (2306.2181*T + 0.30188*T*T + 0.017998*T*T*T) / 3600 * rad
	z := (2306.2181*T + 1.09468*T*T + 0.018203*T*T*T) / 3600 * rad
	th := (2004.3109*T - 0.42665*T*T - 0.041833*T*T*T) / 3600 * rad
	a, de := ra*rad+zeta, dec*rad
	A := math.Cos(de) * math.Sin(a)
	B := math.Cos(th)*math.Cos(de)*math.Cos(a) - math.Sin(th)*math.Sin(de)
	C := math.Sin(th)*math.Cos(de)*math.Cos(a) + math.Cos(th)*math.Sin(de)
	return (math.Atan2(A, B) + z) / rad, math.Asin(math.Max(-1, math.Min(1, C))) / rad
}

func altitude(d, lat, lon, ra, dec float64) float64 {
	h := (siderealDeg(d) + lon - ra) * rad
	s := math.Sin(lat*rad)*math.Sin(dec*rad) + math.Cos(lat*rad)*math.Cos(dec*rad)*math.Cos(h)
	return math.Asin(math.Max(-1, math.Min(1, s))) / rad
}

// Altitude is how high a J2000 position stands above the horizon, in degrees.
// Longitude is positive to the east. Bending of light by the air is left out.
func Altitude(t time.Time, lat, lon, ra, dec float64) float64 {
	d := days(t)
	ra, dec = precess(ra, dec, d)
	return altitude(d, lat, lon, ra, dec)
}

// SunAltitude is how high the Sun stands above the horizon, in degrees.
func SunAltitude(t time.Time, lat, lon float64) float64 {
	d := days(t)
	g := (357.529 + 0.98560028*d) * rad
	l := (280.459 + 0.98564736*d + 1.915*math.Sin(g) + 0.020*math.Sin(2*g)) * rad
	e := (23.439 - 0.00000036*d) * rad
	ra := math.Atan2(math.Cos(e)*math.Sin(l), math.Cos(l)) / rad
	dec := math.Asin(math.Sin(e)*math.Sin(l)) / rad
	return altitude(d, lat, lon, ra, dec)
}

// Step is how finely FirstVisible looks through the night.
const Step = 5 * time.Minute

// FirstVisible finds the first time from start, within the given span, when
// the position is at least minAlt high and the Sun is at most maxSun high.
func FirstVisible(start time.Time, within time.Duration, lat, lon, ra, dec, minAlt, maxSun float64) (time.Time, bool) {
	for t := start; !t.After(start.Add(within)); t = t.Add(Step) {
		if SunAltitude(t, lat, lon) <= maxSun && Altitude(t, lat, lon, ra, dec) >= minAlt {
			return t, true
		}
	}
	return time.Time{}, false
}
