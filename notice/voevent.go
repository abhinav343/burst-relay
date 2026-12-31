package notice

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type param struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type voevent struct {
	XMLName xml.Name `xml:"VOEvent"`
	Ivorn   string   `xml:"ivorn,attr"`
	Role    string   `xml:"role,attr"`
	Date    string   `xml:"Who>Date"`
	Params  []param  `xml:"What>Param"`
	Groups  []struct {
		Params []param `xml:"Param"`
	} `xml:"What>Group"`
	Coords []struct {
		Time string `xml:"Time>TimeInstant>ISOTime"`
		Pos  *struct {
			C1  string `xml:"Value2>C1"`
			C2  string `xml:"Value2>C2"`
			Err string `xml:"Error2Radius"`
		} `xml:"Position2D"`
	} `xml:"WhereWhen>ObsDataLocation>ObservationLocation>AstroCoords"`
	Cites []struct {
		Cite string `xml:"cite,attr"`
	} `xml:"Citations>EventIVORN"`
}

// parseVOEvent reads the XML format that Fermi and SVOM still use.
func parseVOEvent(raw []byte, n *Notice) error {
	var v voevent
	d := xml.NewDecoder(bytes.NewReader(raw))
	d.CharsetReader = func(_ string, in io.Reader) (io.Reader, error) { return in, nil }
	if err := d.Decode(&v); err != nil {
		return fmt.Errorf("not a VOEvent: %w", err)
	}
	var errs []error

	p := map[string]string{}
	add := func(list []param) {
		for _, x := range list {
			if _, seen := p[x.Name]; !seen {
				p[x.Name] = strings.TrimSpace(x.Value)
			}
		}
	}
	add(v.Params)
	for _, g := range v.Groups {
		add(g.Params)
	}

	if n.Mission == "" {
		n.Mission, n.Instrument = fromIvorn(v.Ivorn)
	}
	if s := p["Instrument"]; s != "" && n.Instrument == "" {
		n.Instrument = s
	}
	for _, k := range []string{"TrigID", "Burst_Id", "Event_ID", "event_id", "GraceID"} {
		if p[k] != "" {
			n.setEvent(p[k])
			break
		}
	}
	if n.EventKey == "" {
		errs = append(errs, errors.New("no trigger number"))
	}

	n.Test = v.Role == "test" || p["Test_Submission"] == "true"
	n.NotABurst = p["Def_NOT_a_GRB"] == "true"
	for _, c := range v.Cites {
		if c.Cite == "retraction" {
			n.AlertType = Retraction
			break
		}
		n.AlertType = Update
	}
	if p["Retraction"] == "true" || p["Def_Retraction"] == "true" {
		n.AlertType = Retraction
	}

	errs = append(errs, n.setTime(&n.AlertTime, v.Date))
	if len(v.Coords) > 0 {
		c := v.Coords[0]
		errs = append(errs, n.setTime(&n.TriggerTime, c.Time))
		if c.Pos != nil {
			ra, e1 := strconv.ParseFloat(strings.TrimSpace(c.Pos.C1), 64)
			dec, e2 := strconv.ParseFloat(strings.TrimSpace(c.Pos.C2), 64)
			rad, e3 := strconv.ParseFloat(strings.TrimSpace(c.Pos.Err), 64)
			switch {
			case e1 != nil || e2 != nil:
				errs = append(errs, errors.New("position is not a number"))
			case ra == 0 && dec == 0 && rad == 0:
				// The first Fermi notice has no position yet and says 0, 0, 0.
			default:
				if err := n.setPosition(ra, dec); err != nil {
					errs = append(errs, err)
				} else if e3 == nil {
					n.ErrorDeg = &rad
				}
			}
		}
	}
	return errors.Join(errs...)
}

// fromIvorn reads ivo://nasa.gsfc.gcn/Fermi#GBM_Fin_Pos_... and ivo://org.svom/fsc#...
func fromIvorn(s string) (mission, instrument string) {
	s = strings.TrimPrefix(s, "ivo://")
	host, rest, _ := strings.Cut(s, "/")
	name, tail, _ := strings.Cut(rest, "#")
	if host == "org.svom" {
		return "SVOM", ""
	}
	first, _, _ := strings.Cut(tail, "_")
	return fromParts([]string{name, first})
}
