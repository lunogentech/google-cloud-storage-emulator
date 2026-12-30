package main

import (
	"encoding/xml"
	"fmt"
	"strings"
)

// The subset of JUnit XML that all common readers agree on.
type (
	junitSuites struct {
		XMLName xml.Name `xml:"testsuites"`
		Suite   junitSuite
	}
	junitSuite struct {
		XMLName    xml.Name        `xml:"testsuite"`
		Name       string          `xml:"name,attr"`
		Tests      int             `xml:"tests,attr"`
		Failures   int             `xml:"failures,attr"`
		Errors     int             `xml:"errors,attr"`
		Skipped    int             `xml:"skipped,attr"`
		Time       string          `xml:"time,attr"`
		Properties []junitProperty `xml:"properties>property"`
		Cases      []junitCase     `xml:"testcase"`
	}
	junitProperty struct {
		Name  string `xml:"name,attr"`
		Value string `xml:"value,attr"`
	}
	junitCase struct {
		Class   string        `xml:"classname,attr"`
		Name    string        `xml:"name,attr"`
		Time    string        `xml:"time,attr"`
		Skipped *junitMessage `xml:"skipped"`
		Error   *junitMessage `xml:"error"`
		Failure *junitMessage `xml:"failure"`
		Out     string        `xml:"system-out,omitempty"`
	}
	junitMessage struct {
		Message string `xml:"message,attr"`
		Type    string `xml:"type,attr,omitempty"`
		Text    string `xml:",chardata"`
	}
)

// The suite is part of the test names because some renderers drop most of the class name.
func junitXML(features []feature, s *suite) []byte {
	js := junitSuite{
		Name: fmt.Sprintf("%s (%s %s)", s.name, s.sdk.Name, s.sdk.Version),
		Properties: []junitProperty{
			{"sdk.name", s.sdk.Name}, {"sdk.version", s.sdk.Version},
			{"surface.used", fmt.Sprint(len(s.surface) - len(s.missed))}, {"surface.total", fmt.Sprint(len(s.surface))},
		},
	}
	add := func(c junitCase) {
		js.Tests++
		switch {
		case c.Failure != nil:
			js.Failures++
		case c.Error != nil:
			js.Errors++
		case c.Skipped != nil:
			js.Skipped++
		}
		js.Cases = append(js.Cases, c)
	}
	total := 0.0
	for _, f := range features {
		r := s.results[f.ID]
		total += r.MS
		c := junitCase{Class: s.name + "." + f.Area, Name: s.name + ": " + f.Title + " [" + f.ID + "]", Time: seconds(r.MS)}
		switch r.Status {
		case "pass":
			if r.Note != "" {
				c.Out = "Tested in part: " + r.Note
			}
		case "na":
			c.Skipped = &junitMessage{Message: "not in this library: " + r.Reason}
		case "blocked":
			c.Skipped = &junitMessage{Message: "blocked, " + r.Reason}
		case "fail":
			c.Failure = &junitMessage{Message: r.Reason, Type: "fail", Text: "Expected: " + f.Expect + "\nGot: " + r.Reason}
		default:
			c.Error = &junitMessage{Message: "no valid result reported", Type: "missing"}
		}
		add(c)
	}
	// Problems of the suite itself; missing results already have their own case.
	for _, e := range s.errs {
		if !strings.HasPrefix(e, "no result for ") {
			add(junitCase{Class: s.name + ".Suite", Name: s.name + ": " + e, Time: "0", Error: &junitMessage{Message: e, Type: "suite"}})
		}
	}
	js.Time = seconds(total)
	out, err := xml.MarshalIndent(junitSuites{Suite: js}, "", "  ")
	check(err) // plain strings and numbers always marshal
	return append([]byte(xml.Header), append(out, '\n')...)
}

func seconds(ms float64) string { return fmt.Sprintf("%.3f", ms/1000) }
