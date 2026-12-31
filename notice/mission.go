package notice

import "strings"

// Missions as they appear in topic names and schema addresses.
var missions = map[string]string{
	"adapt": "ADAPT", "agile": "AGILE", "amon": "AMON", "boom": "BOOM", "burstcube": "BurstCube",
	"calet": "CALET", "chime": "CHIME", "dsa110": "DSA-110", "einstein_probe": "Einstein Probe",
	"fermi": "Fermi", "gecam": "GECAM", "glowbug": "Glowbug", "hawc": "HAWC", "heasarc": "HEASARC",
	"icecube": "IceCube", "integral": "INTEGRAL", "ipn": "IPN", "km3net": "KM3NeT", "konus": "Konus-Wind",
	"lvc": "LVK", "lvk": "LVK", "maxi": "MAXI", "neutrino": "Neutrino", "snews": "SNEWS", "snews2": "SNEWS",
	"sk": "Super-Kamiokande", "superk": "Super-Kamiokande", "svom": "SVOM", "swift": "Swift",
}

// fromTopic says what the topic name alone gives away.
//
//	gcn.notices.einstein_probe.wxt.alert    Einstein Probe, WXT
//	gcn.classic.voevent.FERMI_GBM_FIN_POS   Fermi, GBM
func fromTopic(topic string) (mission, instrument string) {
	switch topic {
	case "igwn.gwalert":
		return "LVK", ""
	case "gcn.circulars":
		return "", ""
	}
	if rest, ok := strings.CutPrefix(topic, "gcn.notices."); ok {
		return fromParts(strings.Split(rest, "."))
	}
	if rest, ok := strings.CutPrefix(topic, "gcn.classic."); ok {
		_, name, _ := strings.Cut(rest, ".")
		return fromParts(strings.Split(name, "_"))
	}
	return "", ""
}

func fromParts(p []string) (mission, instrument string) {
	first := strings.ToLower(p[0])
	mission, ok := missions[first]
	if !ok {
		mission = strings.ReplaceAll(p[0], "_", " ")
	}
	if len(p) > 1 {
		switch in := strings.ToUpper(p[1]); in {
		case "GBM", "LAT", "BAT", "XRT", "UVOT", "WXT", "FXT", "GSC", "GRM", "MXT", "VT":
			instrument = in
		case "ECLAIRS":
			instrument = "ECLAIRs"
		}
	}
	return mission, instrument
}

// fromSchema reads .../gcn/notices/<mission>/<instrument>/... out of a $schema address.
func fromSchema(s string) (mission, instrument string) {
	_, rest, ok := strings.Cut(s, "/gcn/notices/")
	if !ok {
		return "", ""
	}
	p := strings.Split(rest, "/")
	if len(p) < 2 || p[0] == "core" {
		return "", ""
	}
	return fromParts(p[:len(p)-1])
}

// fixMission writes a mission name one way however the alert spelled it.
func fixMission(s string) string {
	key := strings.NewReplacer(" ", "_", "-", "").Replace(strings.ToLower(strings.TrimSpace(s)))
	if m, ok := missions[key]; ok {
		return m
	}
	return strings.TrimSpace(s)
}

func kindOf(n *Notice) string {
	switch n.Mission {
	case "LVK":
		return KindGW
	case "IceCube", "Super-Kamiokande", "KM3NeT", "SNEWS", "AMON", "Neutrino":
		return KindNeutrino
	case "CHIME", "DSA-110":
		return KindRadio
	case "BOOM":
		return KindOptical
	case "Einstein Probe", "MAXI":
		return KindXray
	case "HAWC":
		return KindGamma
	case "Fermi":
		if strings.HasPrefix(n.Instrument, "LAT") {
			return KindGamma
		}
		return KindBurst
	case "Swift", "SVOM", "ADAPT", "AGILE", "BurstCube", "CALET", "GECAM", "Glowbug", "INTEGRAL", "IPN", "Konus-Wind":
		return KindBurst
	}
	return KindOther
}
