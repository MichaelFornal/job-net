#!/usr/bin/env python3
"""geo_names_selftest.py -- us_geo (shared geography vocabulary) and the
employer-name tools that build on it.

    python3 geo_names_selftest.py
"""
import json, os, re, sys, tempfile

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)

FAILED = []


def check(name, got, want):
    if got == want:
        print("ok   ", name)
    else:
        print("FAIL ", name, "got", repr(got), "want", repr(want))
        FAILED.append(name)


def test_states_in_shapes():
    import us_geo as G
    for s, want in [("US - Amesbury (MA)", {"MA"}), ("US MA CAT 10", {"MA"}), ("USA MA Devens", {"MA"}),
                    ("MA WOBURN", {"MA"}), ("US | MA | Framingham | 100 Main Street", {"MA"}),
                    ("USA Home Office Framingham MA 550 Cochituate Rd", {"MA"}), ("Woburn MA (Hybrid)", {"MA"}),
                    ("MA", {"MA"}), ("Massachusets", {"MA"}), ("Telecommuter TX", {"TX"}),
                    ("TX - Work from home", {"TX"}), ("VIRTUAL-GA", {"GA"}), ("WFH: GA", {"GA"}),
                    ("PA - Pittsburgh", {"PA"}), ("MI-Admin Office Building", {"MI"}), ("Boston, MA", {"MA"}),
                    ("austin, tx, usa", {"TX"}), ("Raleigh, North Carolina", {"NC"}), ("West Virginia", {"WV"})]:
        check(f"states_in {s!r}", G.states_in(s), want)


def test_states_in_city_names():
    import us_geo as G
    for s, want in [("Manchester, NH", {"NH"}), ("London, KY", {"KY"}), ("Kansas City, MO", {"MO"}),
                    ("Oklahoma City, OK", {"OK"}), ("Virginia Beach, VA", {"VA"}), ("Washington, DC", {"DC"}),
                    ("Washington", {"WA"}), ("Wilmington, DE", {"DE"}), ("San Jose, CA", {"CA"}),
                    ("Indiana, PA", {"PA"})]:
        check(f"states_in {s!r}", G.states_in(s), want)


def test_states_in_foreign_guard():
    import us_geo as G
    for s in ("MA-Casablanca, Morocco", "Toronto, ON, CA", "Potsdam, Brandenburg, DE", "IN - HYDERABAD VIRTUAL",
              "DE-NW-Remote", "CA Ontario Remote", "IN KA BANGALORE Home Office", "Amsterdam, NH, Netherlands",
              "MA0701", "Store MA025", "IT Services", "Magdalena del Mar, Provincia de Lima", "Wakefield WF11 0BE",
              "Halifax NS B2W 6A3", "London, UK"):
        check(f"no state in {s!r}", G.states_in(s), set())


def test_country_class():
    import us_geo as G
    for args, want in [(("", "Boston, MA", ""), "BLANK"), (("United States",), "US"), (("U.S.A.",), "US"),
                       (("États-Unis",), "US"), (("Vereinigte Staaten von Amerika",), "US"), (("Remote- USA",), "US"),
                       (("Massachusetts", "Haverhill, MA, Massachusetts", ""), "US"),
                       (("Boston, MA", "Boston, Massachusetts, Boston, MA", ""), "US"),
                       (("40 hours", "Reno, NV", ""), "BLANK"), (("Remote",), "BLANK"), (("Worldwide",), "BLANK"),
                       (("- None Specified -",), "BLANK"), (("TX", "Austin, TX", ""), "US"), (("OH",), "US"),
                       (("MA", "Casablanca", ""), "FOREIGN"), (("MA", "Boston, MA", ""), "US"),
                       (("CA", "Toronto, ON", ""), "FOREIGN"), (("CA", "San Jose, CA", ""), "US"),
                       (("DE", "Potsdam, Brandenburg", ""), "FOREIGN"), (("DE", "Wilmington, DE", ""), "US"),
                       (("Germany", "Berlin", ""), "FOREIGN"), (("India",), "FOREIGN"),
                       (("OptionOneTech - Boston", "Boston, MA", ""), "BLANK"), (("Redondo Beach ", "", "CA"), "BLANK"),
                       (("Georgia", "Atlanta, GA", ""), "US"), (("Georgia", "Tbilisi", ""), "FOREIGN")]:
        check(f"country_class{args!r}", G.country_class(*args), want)


def test_remote_words():
    import us_geo as G
    for s in ("United States Work at Home", "Anywhere in the U.S.", "WORK AT HOME - OHIO", "WFH", "Telecommuter",
              "Teleworker", "Home-based", "Home Based", "Virtual", "Remote", "Virtual Two, CO"):
        check(f"remote word {s!r}", G.has_remote_word(s), True)
    for s in ("Home Office", "USA Home Office Framingham MA", "Nationwide", "Boston, MA", ""):
        check(f"not remote {s!r}", G.has_remote_word(s), False)


def test_word_codes_and_iso():
    import us_geo as G
    for s, want in [("Remote OR Hybrid", set()), ("Portland, OR", {"OR"}), ("US-IN-Indianapolis", {"IN"}),
                    ("Work from home OK", set()), ("Boise (ID)", {"ID"}), ("Portland ME", set())]:
        check(f"states_in {s!r}", G.states_in(s), want)
    check("country_class AZ", G.country_class("AZ"), "FOREIGN")
    check("country_class AZ Phoenix", G.country_class("AZ", "Phoenix, AZ", ""), "US")
    for s, want in [("Peru, IL", {"IL"}), ("Albuquerque, New Mexico", {"NM"}), ("Casablanca, MA", set()),
                    ("Boston, MA; London, UK", {"MA"})]:
        check(f"states_in {s!r}", G.states_in(s), want)
    check("FOREIGN_RE search", (bool(G.FOREIGN_RE.search("Lima, Peru")), bool(G.FOREIGN_RE.search("Boston, MA"))),
          (True, False))
    check("ISO2 has AZ MO", {"AZ", "MO"} <= G.ISO2_COLLIDE, True)


def test_city_own_country_code():
    import us_geo as G
    for s in ("Berlin, DE", "Munich, DE", "Mumbai, IN", "Bangalore, IN", "Toronto, CA", "Tel Aviv, IL",
              "Remote - US; Berlin, DE", "Mexico City, Mexico", "Remote (Mexico)"):
        check(f"no state in {s!r}", G.states_in(s), set())
    for s, want in [("London, KY", {"KY"}), ("Paris, TX", {"TX"}), ("Lima, OH", {"OH"}),
                    ("Victoria, TX", {"TX"}), ("Mexico, MO", {"MO"}), ("Albuquerque, New Mexico", {"NM"})]:
        check(f"states_in {s!r}", G.states_in(s), want)


def test_us_basis_shapes():
    import remote_us_classify as R
    for loc in ("US - San Francisco", "US, Blue Bell (ICON)", "US Telecommuter", "US \u2013 REMOTE",
                "Work at Home - Any State", "(Multiple states)", "NYC Office", "San Francisco Bay Area",
                "TX - Work from home", "Telecommuter MO"):
        check(f"us_basis {loc!r}", R.us_basis("", "", loc), "location")
    check("country field holds a state", R.us_basis("Massachusetts", "", "Haverhill, MA"), "country")
    check("radancy hours tail", R.us_basis("40 hours", "", "Reno, NV"), "location")
    for loc in ("IN - HYDERABAD VIRTUAL", "Magdalena del Mar, Provincia de Lima", "come join us"):
        check(f"no basis {loc!r}", R.us_basis("", "", loc), "")
    check("foreign stays foreign", R.us_basis("Canada", "", "Toronto"), "")
    check("worldwide unchanged", R.us_basis("", "", "Anywhere"), "worldwide-open")


def test_regions_new_shapes():
    import all_jobs_build as A
    check("(MA) shape", A.regions_of("US - Amesbury (MA)", "", ""), ["MA"])
    check("state in country field", A.regions_of("Haverhill, MA, Massachusetts", "", "Massachusetts"), ["MA"])
    check("pinpoint City, ST country", A.regions_of("Boston, MA", "", "Boston, MA"), ["MA"])
    check("morocco refused", A.regions_of("MA-Casablanca", "", "MA"), [])
    check("RI shape", A.regions_of("US RI Providence", "", ""), ["RI"])


def test_regions_enumeration_cap():
    import all_jobs_build as A
    enum = "AL US; AK US; AZ US; AR US; CO US; MA US"
    check("5+ states via new shapes is not MA", "MA" in A.regions_of(enum, "", ""), False)


def test_is_remote_vocab():
    import ma_remote_build as M, all_jobs_build as A
    def row(**kw):
        r = A.blank_row()
        for k, v in kw.items(): r[A.IDX[k]] = v
        return r
    check("work at home is remote", M.is_remote(row(location="United States Work at Home")), True)
    check("home office is not", M.is_remote(row(location="USA Home Office Framingham MA")), False)
    check("hybrid label wins over remote word", M.is_remote(row(location="Virtual Two, CO", work_mode="Hybrid")), False)
    check("ajb is_remote telecommuter", A.is_remote(row(location="Telecommuter TX")), True)


def test_gate_extras():
    import all_jobs_build as A, remote_us_classify as R
    check("one-arg us_or_blank", (A.us_or_blank_country(""), A.us_or_blank_country("USA"), A.us_or_blank_country("Canada")),
          (True, True, False))
    check("us_or_blank with loc", A.us_or_blank_country("MA", "Boston, MA", ""), True)
    check("STATE_NAMES kept", (len(R.STATE_NAMES), len(R.STATE_ABBR), isinstance(R.STATE_NAMES, list)), (52, 52, True))


def test_fix_round_1():
    import us_geo as G, remote_us_classify as R, all_jobs_build as A
    check("I1 CA AB", R.us_basis("CA", "AB", "Edmonton, AB, CA"), "")
    check("I1 morocco", A.regions_of("MA-Le Siege", "", "MA"), [])
    check("I1 DE", R.us_basis("DE", "", "DE-Duesseldorf"), "")
    check("I1 IL", R.us_basis("IL", "", "IL-Bnei Brak"), "")
    check("I1 CA ok", R.us_basis("CA", "", "San Francisco, CA"), "country")
    check("I1 MA ok", A.regions_of("Boston, MA", "", "MA"), ["MA"])
    for cy, stt, loc in (("IN", "GJ", "Ahmedabad, GJ, IN"), ("IN", "", "Remote (IN)"),
                         ("CO", "", "CO-Barranquilla")):
        check(f"I1 {loc}", R.us_basis(cy, stt, loc), "")
    for sx, want in [("New Brunswick, NJ", "NJ"), ("North Wales, PA 19454", "PA"), ("Lake Wales, FL", "FL"),
                     ("Hamburg, NY #0035", "NY"), ("Greece, NY #0185", "NY"),
                     ("Scotland Memorial Hospital - Laurinburg, NC", "NC"),
                     ("Atrium Health Floyd - Rome, GA", "GA"), ("Ontario, OR", "OR"),
                     ("Little Canada, MN", "MN"), ("Macedonia, OH", "OH"), ("Athens, GA 0506", "GA"),
                     ("London, KY 2666", "KY"), ("Panama City, FL 0448", "FL")]:
        check(f"I2 {sx!r}", G.states_in(sx), {want})
    for sx in ("Perth, WA, Australia", "Edmonton, AB, CA", "Toronto, ON, CA", "Berlin, DE", "Mumbai, IN",
               "Brazil, MA, S\u00e3o Luis", "Remote (Canada)", "Bangalore, IN"):
        check(f"I2 foreign {sx!r}", G.states_in(sx), set())
    for sx in ("Remote_US", "RemoteUS", "US_Remote", "Remote-US", "remote"):
        check(f"remote word {sx!r}", G.has_remote_word(sx), True)
    for sx in ("Home Office", "Nationwide", "Remoteness"):
        check(f"no remote word {sx!r}", G.has_remote_word(sx), False)


def test_fix_round_2():
    import time, us_geo as G, remote_us_classify as R, all_jobs_build as A
    for cy, stt, loc in (("IN", "Indiana", "Gurugram, Haryana"), ("IN", "Indiana", "Bengaluru, Karnataka, India"),
                         ("IN", "Indiana", "Mumbai"), ("CA", "California", "Toronto, Ontario"),
                         ("CA", "California", "British Columbia; Vancouver"), ("ID", "Idaho", "Jakarta"),
                         ("CO", "Colorado", "Bogot\u00e1"), ("DE", "DE", "Munich, Remote"), ("DE", "DE", "Hamburg"),
                         ("MA", "MA", "MA-Casablanca")):
        check(f"R15.1 {cy}/{stt}/{loc}", G.country_class(cy, loc, stt), "FOREIGN")
    check("R15.1 regions", A.regions_of("MA-Casablanca", "MA", "MA"), [])
    check("R15.1 US", G.country_class("MA", "Massachusetts", "Remote") , "US")
    # M6 (R25): the MA-only carve-out is gone; the general rule (state field must be the
    # exact code, or the location must prove it) reads a bare "Remote" location as FOREIGN.
    check("R15.1 general rule, no MA carve-out", G.country_class("MA", "Remote", "Massachusetts"), "FOREIGN")
    bad = ["X, MA " + "1" * 5000 + "z", "a," * 3000 + " MA", "Boston" + ", x" * 2000 + ", MA" + " 12345" * 500 + "!",
           "(" * 3000 + "MA"]
    for i, t in enumerate(bad):
        t0 = time.perf_counter()
        G.states_in(t); G.country_class("MA", t, "MA"); R.us_basis("", "", t)
        dt = (time.perf_counter() - t0) * 1000
        check(f"redos bounded #{i} ({dt:.1f} ms)", dt < 2000, True)
    for sx, want in [("Melbourne, FL, US", "FL"), ("Paris, TX, US", "TX"), ("London, KY, US", "KY"),
                     ("Vancouver, WA, US", "WA"), ("Panama City, FL, US", "FL"),
                     ("Dublin, OH / Hybrid", "OH"), ("Dublin, CA- Emerald Valley", "CA")]:
        check(f"R15 {sx!r}", G.states_in(sx), {want})
    for sx in ("Perth, WA - Australia", "Chennai, TN - India", "Curitiba, PR - Brasil", "Imperatriz, MA - Brazil",
               "Berlin, DE - Remote"):
        check(f"R15 foreign {sx!r}", G.states_in(sx), set())


def test_canon_country():
    import contract_common as cc
    r = cc.row(location="Haverhill, MA", country="Massachusetts")
    check("state name moves out of country", (r["state"], r["country"]), ("MA", "United States"))
    r = cc.row(location="Boston, Massachusetts", country="Boston, MA")
    check("City, ST country", (r["city"], r["state"], r["country"]), ("Boston", "MA", "United States"))
    check("hours garbage blanked", cc.row(location="Reno, NV", country="40 hours")["country"], "")
    check("foreign untouched", cc.row(location="Berlin", country="Germany")["country"], "Germany")
    check("morocco untouched", cc.row(location="Casablanca", country="MA")["country"], "MA")
    check("cc.work_mode hybrid", cc.work_mode(text="Hybrid"), "Hybrid")
    check("US spelling fast path", cc.row(country="United States")["country"], "United States")


def test_final_wave_work_mode():
    import contract_common as cc
    # I2 (R25): the pre-Plan-2 literal "remote" then "hybrid" substring tests, nothing wider;
    # build-time is_remote carries the wider vocabulary on LOCATION text.
    check("I2 (Hybrid Telework)", cc.work_mode(text="(Hybrid Telework)"), "Hybrid")
    check("I2 Virtual Sitter", cc.work_mode(text="Virtual Sitter"), "")
    check("I2 Remote", cc.work_mode(text="Remote"), "Remote")
    check("I2 Telecommuter (title text) not widened", cc.work_mode(text="Telecommuter"), "")
    check("I2 Hybrid/Remote order kept", cc.work_mode(text="Hybrid/Remote"), "Remote")
    check("I2 flags win", (cc.work_mode(True, None, "Hybrid"), cc.work_mode(None, True, "Remote")), ("Remote", "Hybrid"))


def test_final_wave_canon_country():
    import contract_common as cc
    # placeholders blanked; remote-ish words kept (F5 refuses them downstream)
    for v in ("40 hours", "1 hours", "Day shift", "Night shift", "Full-time", "Part-time", "Regular", "Temporary",
              "On-site", "Onsite", "Hybrid", "N/A", "None", "- None Specified -"):
        check(f"I3 placeholder {v!r} blanked", cc.row(location="Reno, NV", country=v)["country"], "")
    for v in ("Remote", "Worldwide", "Global", "Anywhere"):
        check(f"I3 {v!r} kept", cc.row(country=v)["country"], v)
    check("I3 Remote kept (bare)", cc.row(country="Remote")["country"], "Remote")
    # strong proof only
    r = cc.row(country="Massachusetts", location="Haverhill, MA")
    check("I3 state name -> code", (r["country"], r["state"]), ("United States", "MA"))
    r = cc.row(country="Pennsylvania", location="Moosic, PA, Pennsylvania", state="PA")
    check("I3 state kept when set", (r["country"], r["state"]), ("United States", "PA"))
    check("I3 Georgia/Tbilisi stays", cc.row(country="Georgia", location="Tbilisi")["country"], "Georgia")
    check("I3 Georgia/Georgia stays", cc.row(country="Georgia", location="Georgia", state="Georgia")["country"], "Georgia")
    r = cc.row(country="Georgia", location="Atlanta", state="GA")
    check("I3 Georgia + GA state", (r["country"], r["state"]), ("United States", "GA"))
    r = cc.row(country="Georgia", location="Atlanta, GA, USA")
    check("I3 Georgia + US-marked GA", (r["country"], r["state"]), ("United States", "GA"))
    r = cc.row(country="Reno, NV")
    check("I3 City, non-collide ST", (r["country"], r["city"], r["state"]), ("United States", "Reno", "NV"))
    r = cc.row(country="Boston, MA", state="MA")
    check("I3 City, collide ST == state", (r["country"], r["city"]), ("United States", "Boston"))
    r = cc.row(country="Kitchener, CA", location="Kitchener, Ontario")
    check("I3 Kitchener, CA stays", (r["country"], r["state"]), ("Kitchener, CA", ""))
    for c, loc, st in (("Malsch, DE", "Malsch", ""), ("GA, IN", "Gandhinagar", ""), ("Kitchener, CA", "Kitchener, CA", ""),
                       ("Boston, MA", "Boston, MA", "")):
        check(f"I3 bare US-form shape is not proof {c!r}", cc.row(country=c, location=loc, state=st)["country"], c)
    r = cc.row(country="TX", location="Dallas, TX")
    check("I3 non-ISO code", (r["country"], r["state"]), ("United States", "TX"))
    check("I3 non-ISO code, no location", cc.row(country="OH")["country"], "United States")
    for c, loc, st, want in (("CA", "San Jose, CA", "CA", "United States"), ("CA", "San Jose, CA, USA", "", "United States"),
                             ("CA", "San Jose, CA", "", "CA"), ("CA", "Toronto, ON", "", "CA"), ("MA", "Casablanca", "", "MA"),
                             ("DE", "Wilmington, DE", "", "DE"), ("IN", "Indianapolis, IN, United States", "", "United States"),
                             ("CA", "Toronto, ON, United States", "", "CA")):
        check(f"I3 collide code {c}/{loc}/{st}", cc.row(country=c, location=loc, state=st)["country"], want)
    r = cc.row(country="Puerto Rico", location="Juncos, Juncos, Puerto Rico")
    check("I3 Puerto Rico is in the state table", (r["country"], r["state"]), ("United States", "PR"))
    r = cc.row(country="Hawthorne, California", location="Hawthorne, CA, USA")
    check("I3 City, full state name", (r["country"], r["city"], r["state"]), ("United States", "Hawthorne", "CA"))
    check("I3 City, Georgia needs GA proof", cc.row(country="Tbilisi, Georgia")["country"], "Tbilisi, Georgia")
    for c in ("Germany", "CAN", "ON", "AB", "Redondo Beach ", "Flexible", "Not Location Specific", "NA", "na"):
        check(f"I3 untouched {c!r}", cc.row(country=c, location="")["country"], c)
    r = cc.row(country=12345, location=None, state=None)
    check("I3 non-str coerced, never raises", isinstance(r, dict), True)
    r = cc.row(country="Massachusetts", location=["Haverhill", "MA"], state=0)
    check("I3 odd types never raise", r["country"] in ("United States", "Massachusetts"), True)


def test_radancy_attr_tail():
    import radancy_fetch as RF
    check("attribute tail stripped", RF.split_location("Reno, NV, Remote, Regular, Full-time, Day shift, 40 hours"),
          ("Reno", "NV", "United States"))


def test_bamboo_remote_guard():
    import ats_fetch as AF
    check("lt=1 maps Remote", AF.BAMBOO_LOCATION_TYPE.get("1"), "Remote")
    check("field title guarded", bool(AF.FIELD_ROLE_RE.search("Regional Sales Representative-TX")), True)
    check("office title not guarded", bool(AF.FIELD_ROLE_RE.search("Logistics Coordinator REMOTE")), False)


def test_workday_remote_words():
    import workday_fetch as WF
    for t in ("Telework", "WFH eligible", "Home-based"):
        check("workday remote " + t, WF.work_mode_of("", t)[0], "Remote")


def _r(**kw):
    import all_jobs_build as A
    r = A.blank_row()
    for k, v in kw.items(): r[A.IDX[k]] = v
    return r


def test_employer_town():
    import geo_infer as GI
    eg = GI.EmployerGeo()
    for i in range(3):
        eg.observe(_r(company="Boston Dynamics", job_key=f"ats|workday|bostondynamics|r{i}", location="Waltham, MA"))
    got = eg.resolve_state(_r(company="Boston Dynamics", job_key="ats|workday|bostondynamics|r9", location="Waltham Office (POST)"))
    check("bare town resolves", got, ("MA", "inferred (employer town)"))
    eg.observe(_r(company="TJX", job_key="ats|workday|tjx|a", location="Andover, MA"))
    eg.observe(_r(company="TJX", job_key="ats|workday|tjx|b", location="Andover, MA"))
    eg.observe(_r(company="TJX", job_key="ats|workday|tjx|c", location="Andover, Hampshire", country="United Kingdom"))
    check("foreign twin blocks", eg.resolve_state(_r(company="TJX", job_key="ats|workday|tjx|z", location="Andover")), None)
    check("UK postcode never a candidate", eg.resolve_state(_r(company="TJX", job_key="ats|workday|tjx|y", location="Wakefield WF11 0BE")), None)
    check("town_of strips tags", GI.town_of("Waltham Campus - Bldg 2"), "waltham")


def test_tenant_default():
    import geo_infer as GI
    eg = GI.EmployerGeo()
    for i in range(25):
        eg.observe(_r(company="BILH", job_key=f"ats|workday|bilh|{i}", location=f"Town{i}, MA"))
    check("facility gets tenant state",
          eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|x", location="Beth Israel Deaconess Hospital-Plymouth")),
          ("MA", "inferred (tenant default)"))
    check("remote never takes tenant default",
          eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|y", location="Beth Israel Lahey Health", remote="True")), None)


def test_tenant_default_foreign_and_placeholder():
    import geo_infer as GI
    eg = GI.EmployerGeo()
    for i in range(40):
        eg.observe(_r(company="BILH", job_key=f"ats|workday|bilh|{i}", location=f"Town{i}, MA"))
    for loc in ("Tel Aviv Office", "Tel Aviv - Israel", "Tel Aviv Campus", "Dublin Office",
                "Toronto Office", "Beth Israel, Tel Aviv", "Israel Medical Center Tel Aviv"):
        check("foreign blocked: " + loc, eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|f", location=loc)), None)
    check("Beth Israel still MA", eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|g",
          location="Beth Israel Deaconess Hospital-Plymouth")), ("MA", "inferred (tenant default)"))
    check("placeholder never defaults", eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|h",
          location="Multiple Locations")), None)
    check("HQ may default", eg.resolve_state(_r(company="BILH", job_key="ats|workday|bilh|i", location="HQ")),
          ("MA", "inferred (tenant default)"))


def test_bare_spool():
    import geo_infer as GI
    eg = GI.EmployerGeo(lambda r: False)
    for i in range(3):
        eg.observe(_r(company="BD", job_key=f"ats|workday|bd|r{i}", location="Waltham, MA"))
    sp = GI.BareSpool(eg)
    sp.add(_r(company="BD", job_key="ats|workday|bd|n1", title="t1", location="Waltham Office"))
    sp.add(_r(company="Zed", job_key="zed|1", title="t2", location="Nowhere"))
    got = [(r[GI._KEY], st, b) for r, st, b in sp.resolve()]
    sp.close()
    check("spool re-reads resolved rows only", got, [("ats|workday|bd|n1", "MA", "inferred (employer town)")])
    check("spool dir removed", os.path.exists(sp.dir), False)


def test_city_gazetteer_guards():
    import geo_infer as GI
    eg = GI.EmployerGeo()
    for i in range(30):
        eg.observe(_r(company=f"C{i}", job_key=f"k{i}", location="Little Rock, AR"))
        eg.observe(_r(company=f"L{i}", job_key=f"l{i}", location="Lebanon, NH"))
    rem = _r(company="UASYS", job_key="ats|workday|uasys|1", title="Access Coordinator - Remote", location="Little Rock", remote="True")
    check("remote word + city -> inferred", eg.resolve_city(rem), "inferred (us city)")
    onsite = _r(company="UASYS", job_key="ats|workday|uasys|2", title="Access Coordinator III", location="Little Rock", remote="True")
    check("flag alone is not enough", eg.resolve_city(onsite), "")
    amb = _r(company="X", job_key="x", title="Remote Analyst", location="Lebanon", remote="True")
    check("ambiguous city refused", eg.resolve_city(amb), "")


def test_workday_channel_names():
    sys.modules.pop("workday_names", None)
    import workday_names as wf      # leaf module: workday_fetch loads a huge ledger at import
    check("equest -> tenant", wf.company_of("statestreet", "equest"), "Statestreet")
    check("broadbean_external -> tenant", wf.company_of("bitsight", "broadbean_external"), "Bitsight")
    check("normal site kept", wf.company_of("ngc", "Northrop_Grumman_External_Site"), "Northrop Grumman")
    cn = wf.channel_names([("a", "Lateral_Hires"), ("b", "Lateral_Hires"), ("c", "Lateral_Hires"), ("d", "AcmeCareers")])
    check("shared site name is a channel", "Lateral Hires" in cn, True)
    check("unshared name is not", "Acme" in cn, False)
    check("data-derived channel falls back", wf.company_of("a", "Lateral_Hires", cn), "A")
    check("eQuest camel", wf.company_of("acme", "eQuest"), "Acme")


def test_workday_fetch_reexports():
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "workday_fetch.py")).read()
    check("workday_fetch re-imports names", "from workday_names import" in src, True)
    check("main builds channels", "_CHANNELS = channel_names(" in src, True)


def test_company_alias():
    import company_alias as CA
    check("spacing-blind fold", CA.fold("State Street") == CA.fold("Statestreet"), True)
    check("suffix-blind fold", CA.fold("Acme, Inc.") == CA.fold("ACME"), True)
    check("ampersand", CA.fold("Smith & Co"), CA.fold("Smith and Company"))
    check("manual alias", CA.canon_key("MGB") == CA.canon_key("Mass General Brigham"), True)
    check("masscareers", CA.canon_key("MassCareers"), CA.canon_key("Commonwealth of Massachusetts"))
    check("unknown name stable", CA.canon_key("Formlabs"), CA.fold("Formlabs"))
    check("bad file means no aliases", CA._load("/nonexistent/x.json"), {})


def test_alias_build():
    import csv, tempfile, json
    import company_alias_build as B
    d = tempfile.mkdtemp()
    m = os.path.join(d, "m.csv")
    hdr = ["company", "title", "state", "source", "apply_url", "job_url"]
    rows = []
    for i in range(6):     # 6 rare keys: direct Acme Robotics, republished as "AcmeRobo"
        rows.append(["Acme Robotics", "Unique Role %d" % i, "MA", "greenhouse", "https://boards.greenhouse.io/acme/%d" % i, ""])
        rows.append(["Acme", "Unique Role %d" % i, "MA", "himalayas", "https://himalayas.app/jobs/%d" % i, ""])
    for i in range(6):     # common title (3 direct employers) -> not rare
        for c in ("X1", "X2", "X3"):
            rows.append([c, "Software Engineer", "CA", "greenhouse", "https://boards.greenhouse.io/%s/%d" % (c, i), ""])
        rows.append(["Roboco", "Software Engineer", "CA", "himalayas", "https://himalayas.app/x/%d" % i, ""])
    for i in range(3):     # too few shared keys
        rows.append(["Few Inc", "Few Role %d" % i, "", "greenhouse", "https://boards.greenhouse.io/few/%d" % i, ""])
        rows.append(["FewRep", "Few Role %d" % i, "", "himalayas", "https://himalayas.app/f/%d" % i, ""])
    with open(m, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(hdr)
        w.writerows(rows)
    auto, ranked, disp = B.build(m)
    check("republisher label mapped to direct", auto, {"acme": "Acme Robotics"})
    # R20: rare-title overlap needs name evidence
    m2 = os.path.join(d, "m2.csv")
    rr = []
    for i in range(5):
        for rep_c, dir_c, tag in (("Acme Robotics", "Acme", "a"), ("QuoteMachine", "Real Ventures", "b"),
                                  ("MGB", "Mass General Brigham", "c")):
            t = "Rare %s %d" % (tag, i)
            rr.append([dir_c, t, "MA", "greenhouse", "https://boards.greenhouse.io/%s/%d" % (tag, i), ""])
            rr.append([rep_c, t, "MA", "himalayas", "https://himalayas.app/%s/%d" % (tag, i), ""])
    with open(m2, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(hdr)
        w.writerows(rr)
    a2, _, _ = B.build(m2)
    check("prefix/contain pairs", a2.get("acmerobotics"), "Acme")
    check("no name evidence -> no pair", "quotemachine" in a2, False)
    check("initialism pairs", a2.get("mgb"), "Mass General Brigham")
    auto2, _, _ = B.build(m, prior={"deny": ["acme"]})
    check("deny honoured", auto2, {})
    auto3, _, _ = B.build(m, max_rows=4)
    check("max-rows prefix", auto3, {})


def test_bamboo_company():
    import ats_fetch as A
    check("no session -> slug title, no network", A.bamboo_company(None, "acme-corp"), "Acme Corp")
    page = '<title>\n\tBambooHR\n</title><meta property="og:site_name" content="Studios Architecture"/>'
    check("og:site_name read", A._bh_name_of(page), "Studios Architecture")
    check("generic title ignored", A._bh_name_of("<title>BambooHR</title>"), "")
    check("title stripped", A._bh_name_of("<title>Careers at Foo &amp; Bar</title>"), "Foo & Bar")
    check("suffix stripped", A._bh_name_of("<title>Foo - Careers</title>"), "Foo")


def test_names_fix_round_1():
    import company_alias as CA, company_alias_build as B, workday_names as W, ats_fetch as A
    for raw, want in (("Group", "group"), ("USA", "usa"), ("The Company", "thecompany"),
                      ("Holding Co", "holdingco"), ("International", "international"),
                      ("株式会社", "株式会社"), ("YA Group", "yagroup"), ("", "")):
        check("short key " + repr(raw), CA.canon_key(raw), want)
    for raw, want in (("International Paper", "internationalpaper"), ("US Foods", "usfoods"),
                      ("USA Today", "usatoday"), ("Acme Holdings Inc", "acme"),
                      ("The Home Depot", "homedepot"), ("Nestlé", "nestle"), ("L'Oréal", "loreal")):
        check("fold " + raw, CA.fold(raw), want)
    for a, b, want in (("General Dynamics", "General Motors", False), ("American Express", "American Airlines", False),
                       ("United Health Group", "United Airlines", False), ("Boston Children's", "Boston Medical Center", False),
                       ("Meta", "Metadata", False), ("Acme", "Acme Robotics", True), ("Kaiser", "Kaiser Permanente", True),
                       ("Walmart Internal", "Walmart", True), ("Emory University", "Emory", True),
                       ("Syneos Health India Private Limited", "Syneos Health", True),
                       ("MGB", "Mass General Brigham", True), ("Statestreet", "State Street", True),
                       ("Washington State", "Washington Department of Natural Resources", False),
                       ("Discovery Management", "Discovery Village Quincy Community", False),
                       ("Texas Children's", "Texas Instruments", False), ("Liberty Mutual", "Liberty Utilities", False),
                       ("GM", "General Mills", False)):
        check("evidence %s/%s" % (a, b), B.name_evidence(a, CA.fold(a), b, CA.fold(b)), want)
    check("data-derived generic first word", B.name_evidence("Zed", "zed", "Zed Labs", "zedlabs", frozenset(["zed"])), False)
    check("rare-key QuoteMachine/Real Ventures", B.name_evidence("QuoteMachine", "quotemachine", "Real Ventures", "realventures"), False)
    check("static channel word beats tenant prefix", W.company_of("universityofrochester", "University"), "Universityofrochester")
    check("static Early", W.company_of("earlybird", "Early"), "Earlybird")
    page2 = '<meta name="description" content="Apply now"/><meta content="Real Co" property="og:site_name"/>'
    check("meta tags not crossed", A._bh_name_of(page2), "Real Co")
    check("bbh seed removed", "bbh" in CA._load(), False)
    cn = W.channel_names([(t, "BDO") for t in ("bdouk", "bdous", "bdoca")])
    check("bdouk keeps BDO", W.company_of("bdouk", "BDO", cn), "BDO")
    check("csiweb keeps CSI", W.company_of("csiweb", "CSI", frozenset(["CSI"])), "CSI")
    check("channel words fold once", W._is_channel("Lateral Hires", frozenset(["Lateral Hires"])), True)
    page = "<meta content=\"Children's Hospital\" property=\"og:site_name\"/>"
    check("content-first order + apostrophe", A._bh_name_of(page), "Children's Hospital")
    check("apostrophe value", A._bh_name_of("<meta property='og:site_name' content=\"Kid's Co\">"), "Kid's Co")

    class R:
        def __init__(self, c, t=""):
            self.status_code, self.text = c, t

    class S:
        def __init__(self, seq):
            self.seq, self.n = list(seq), 0

        def get(self, url, timeout=0):
            self.n += 1
            return self.seq.pop(0)
    A._bh_names, A._bh_names_dirty, A._bh_name_fetches = {}, False, 0
    A.throttle = lambda p: None
    slowed = []
    A.slow_down = lambda p: slowed.append(p)
    s = S([R(429), R(200, '<meta property="og:site_name" content="Real Co">')])
    check("429 returns fallback", A.bamboo_company(s, "rc"), "Rc")
    check("429 slowed down", slowed, ["bamboohr"])
    check("429 not cached", "rc" in A._bh_names, False)
    check("then 200 fetches real name", A.bamboo_company(s, "rc"), "Real Co")
    check("200 cached", A._bh_names.get("rc"), "Real Co")
    s2 = S([R(500), R(403), R(404)])
    for _ in range(2):
        A.bamboo_company(s2, "zz")
    check("5xx/403 uncached", "zz" in A._bh_names, False)
    A.bamboo_company(s2, "zz")
    check("404 cached fallback", A._bh_names.get("zz"), "Zz")
    A.BH_NAME_BUDGET = 0
    s3 = S([R(200, "")])
    check("past budget: fallback, no fetch, uncached", (A.bamboo_company(s3, "bb"), s3.n, "bb" in A._bh_names), ("Bb", 0, False))
    A.BH_NAME_BUDGET = 2000
    A._bh_names, A._bh_names_dirty = {}, False


def test_r23_precision_pins():
    import us_geo as G, remote_us_classify as R
    import ma_remote_build as M, all_jobs_build as A
    check("F1 country-code list", G.states_in("GB / DE / FR / NO / DK / SE / FI / PT / ES / BE / NL / IT /"), frozenset())
    check("F1 parenthesised ;-list", G.states_in("Remote (GB; DE; FR; NO; DK; SE)"), frozenset())
    check("F2 DE_Ulm", (G.country_class("DE", "DE_Ulm, Remote, 100 % Home-Office", "Delaware"),
                        R.us_basis("DE", "Delaware", "DE_Ulm, Remote, 100 % Home-Office")), ("FOREIGN", ""))
    check("F2 DE remote", (G.country_class("DE", "remote", "Delaware"), R.us_basis("DE", "Delaware", "remote")),
          ("FOREIGN", ""))
    check("F2 IN-Remote", (G.country_class("IN", "IN-Remote", "Indiana"), R.us_basis("IN", "Indiana", "IN-Remote")),
          ("FOREIGN", ""))
    check("F2 CA SF still US", R.us_basis("CA", "", "San Francisco, CA"), "country")
    check("F3 Georgia/Georgia", G.country_class("Georgia", "Georgia", ""), "FOREIGN")
    check("F3 Georgia state Georgia", G.country_class("Georgia", "Georgia", "Georgia"), "FOREIGN")
    check("F3 Georgia Tbilisi", G.country_class("Georgia", "Tbilisi"), "FOREIGN")
    check("F3 Georgia Atlanta GA", G.country_class("Georgia", "Atlanta, GA", ""), "US")
    for c, st in (("Andorra", "New York"), ("T\u00fcrkiye", "Indiana"), ("Allemagne", "Delaware")):
        check("F4 " + c, (G.country_class(c, "", st), R.us_basis(c, st, "")), ("FOREIGN", ""))
    r = A.blank_row()
    r[A.IDX["country"]] = "Worldwide"; r[A.IDX["location"]] = "Remote"; r[A.IDX["remote"]] = "True"
    check("F5 infer_candidate Worldwide", M.infer_candidate(r), False)


def test_final_wave_us_geo():
    import us_geo as G
    for sx in ("CA-ON-Markham", "CA-AB Olds", "CA-QC-Laval", "CA-BC-Vancouver; CA-ON-Toronto"):
        check(f"M2 Canada province shape {sx!r}", G.states_in(sx), frozenset())
    check("M2 country_class CA + province shape", G.country_class("CA", "CA-ON-Markham", ""), "FOREIGN")
    for sx, want in [("US-CA-San Jose", {"CA"}), ("Los Angeles, CA ON-SITE", {"CA"}),
                     ("CA-San Jose", set()), ("CA-ON-SITE", set())]:      # R26: no US marker -> no CA
        check(f"M2 US shapes kept {sx!r}", G.states_in(sx), frozenset(want))
    check("milano is a foreign city", bool(G.FOREIGN_RE.search("Milano")), True)


def _tenant(eg, t, n, loc, co=None, **kw):
    for i in range(n):
        eg.observe(_r(company=co or t, job_key=f"ats|workday|{t}|s{len(loc)}_{i}", location=loc.format(i=i), **kw))


def _elsewhere(eg, loc, n=3):
    for i in range(n):
        eg.observe(_r(company=f"Other{i}", job_key=f"other{i}|{loc}", location=loc))


def test_final_wave_tenant_default():
    import geo_infer as GI

    def res(eg, t, loc, **kw):
        return eg.resolve_state(_r(company=t, job_key=f"ats|workday|{t}|x", location=loc, **kw))
    TD = ("MA", "inferred (tenant default)")
    # zealandpharma: 30 MA rows + 62 Danish rows -> foreign rows count in the denominator
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "zealandpharma", 30, "Cambridge, MA, US")
    _tenant(eg, "zealandpharma", 62, "S\u00f8borg, Denmark")
    check("I1 zealandpharma Sydmarken 11", res(eg, "zealandpharma", "Sydmarken 11"), None)
    check("I1 zealandpharma street address", res(eg, "zealandpharma", "Knud H\u00f8jgaards Vej 7"), None)
    # a foreign country with NO location still counts against the tenant
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "acmeg", 25, "Town{i}, MA")
    for i in range(5):
        eg.observe(_r(company="acmeg", job_key=f"ats|workday|acmeg|g{i}", location="", country="Germany"))
    check("I1 blank-location foreign rows in denominator", res(eg, "acmeg", "Collamore"), None)
    # amylyx: US-region phrases and multi-city lists
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "amylyx", 32, "Cambridge, MA")
    for loc in ("Chicago, IL", "Minneapolis, MN", "Milwaukee, WI"):
        _elsewhere(eg, loc)
    for loc in ("Chicago, Minneapolis, or Milwaukee", "US - West", "US - Midwest", "US - Mid-Atlantic", "Midwest",
                "Northeast Region", "New England", "North America", "Americas", "United States", "USA"):
        check(f"I1 amylyx {loc!r}", res(eg, "amylyx", loc), None)
    # bostondynamics: a bare town the corpus states in another state
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "bostondynamics", 40, "Waltham, MA")
    check("I1 Savannah with no corpus evidence defaults", res(eg, "bostondynamics", "Savannah"), TD)
    _elsewhere(eg, "Savannah, GA")
    _elsewhere(eg, "Billerica, MA")
    check("I1 bostondynamics Savannah (stated GA elsewhere)", res(eg, "bostondynamics", "Savannah"), None)
    check("I1 town stated in the tenant's state still defaults", res(eg, "bostondynamics", "Billerica"), TD)
    for loc in ("Springfield, MA", "Springfield, IL", "Springfield, MO"):
        _elsewhere(eg, loc)
    check("I1 town split with no majority keeps the default", res(eg, "bostondynamics", "Springfield"), TD)
    _elsewhere(eg, "Lancaster, PA", 4)
    _elsewhere(eg, "Lancaster, MA", 1)
    check("I1 town stated mostly elsewhere refuses", res(eg, "bostondynamics", "Lancaster"), None)
    check("I1 a refused part anywhere in the location", res(eg, "bostondynamics", "Main Campus - Savannah"), None)
    check("I1 first part keeps the office/campus strip", res(eg, "bostondynamics", "Savannah Office - Bldg 2"), None)
    _elsewhere(eg, "Elizabeth, NJ")
    check("I1 'X and Y' facility is one part", res(eg, "bostondynamics", "Mary and Elizabeth - UMC"), TD)
    eg2 = GI.EmployerGeo(lambda r: False)
    _tenant(eg2, "brownhealth", 30, "Providence, RI")
    _elsewhere(eg2, "BH, HI", 4)
    _elsewhere(eg2, "Cranston, RI", 4)
    _elsewhere(eg2, "Bradley, IL", 4)
    check("I1 an abbreviation part never refuses", res(eg2, "brownhealth", "BH-Cranston-Bradley Center"),
          ("RI", "inferred (tenant default)"))
    # wellington: a country the curated FOREIGN_RE does not list
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "wellington", 30, "Boston, MA, United States")
    for loc in ("Luxembourg, Luxembourg", "Yangon, Myanmar", "Phnom Penh, Cambodia", "Office - Luxembourg"):
        check(f"I1 wellington {loc!r}", res(eg, "wellington", loc), None)
    # intersystems: Milano (foreign city) and a foreign-heavy tenant
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "intersystems", 39, "Boston, MA, USA")
    check("I1 intersystems Milano", res(eg, "intersystems", "Milano"), None)
    _tenant(eg, "intersystems", 12, "Edinburgh, UK")
    check("I1 intersystems foreign-heavy tenant", res(eg, "intersystems", "Collamore"), None)
    # lesley: placeholders never take a default
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "lesley", 21, "Cambridge, MA")
    for loc in ("No Office Location", "No Location", "Not Specified", "TBD", "Location TBD", "To Be Determined",
                "Unknown", "N/A"):
        check(f"I1 lesley {loc!r}", res(eg, "lesley", loc), None)
    # the employer stated this town abroad (or in two states): no tenant default
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "tjxx", 30, "Town{i}, MA")
    eg.observe(_r(company="tjxx", job_key="ats|workday|tjxx|uk", location="Andover, Hampshire", country="United Kingdom"))
    check("I1 town stated abroad by the employer", res(eg, "tjxx", "Andover"), None)
    check("I1 facility still defaults", res(eg, "tjxx", "Andover Medical Pavilion"), TD)
    # BILH-style facility rows keep the tenant default
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "bilh", 40, "Town{i}, MA")
    check("I1 BILH facility -> MA", res(eg, "bilh", "Beth Israel Deaconess Hospital-Plymouth"), TD)
    check("I1 BILH HQ -> MA", res(eg, "bilh", "HQ"), TD)
    # a town beside the country is a place; the country alone is not
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "houma", 2, "Houma, United States", state="LA")
    check("I1 'Houma, United States' employer town", res(eg, "houma", "Houma, United States"), ("LA", "inferred (employer town)"))
    _tenant(eg, "usx", 3, "United States", state="TX")
    check("I1 bare 'United States' is no town", res(eg, "usx", "United States"), None)
    # a stateless country-name row still lends nothing to the employer town, but a stated one does
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "bcc", 2, "Bolivia", state="NC")
    check("I1 Bolivia, NC employer town", res(eg, "bcc", "Bolivia"), ("NC", "inferred (employer town)"))
    # the employer-town path is untouched by the tenant-only guards
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "bd2", 3, "Savannah, GA")
    _tenant(eg, "bd2", 30, "Waltham, MA")
    check("I1 employer town still resolves", res(eg, "bd2", "Savannah"), ("GA", "inferred (employer town)"))


def test_final_wave_tenant_spool():
    import geo_infer as GI
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "bdsp", 40, "Waltham, MA")
    _elsewhere(eg, "Savannah, GA")
    sp = GI.BareSpool(eg)
    for loc in ("Savannah", "Waltham Office (POST)", "Collamore"):
        sp.add(_r(company="bdsp", job_key=f"ats|workday|bdsp|{loc}", location=loc))
    got = sorted((r[GI._LOC], st, b) for r, st, b in sp.resolve())
    sp.close()
    check("I1 spool applies the corpus-town refusal", got,
          [("Collamore", "MA", "inferred (tenant default)"), ("Waltham Office (POST)", "MA", "inferred (employer town)")])


def test_final_wave_ambiguous_regions():
    import geo_infer as GI
    check("M7 region words are ambiguous cities",
          {"americas", "emea", "apac", "latam", "north america", "europe"} <= GI.AMBIGUOUS_CITY, True)
    eg = GI.EmployerGeo(lambda r: True)
    for i in range(40):
        eg.observe(_r(company=f"C{i}", job_key=f"k{i}", location="Americas, TX"))
    check("M7 'Americas' never a us city", eg.resolve_city(_r(company="X", job_key="x", title="Remote Analyst",
                                                              location="Americas", remote="True")), "")


def test_final_wave_bare_code_basis():
    import ma_remote_build as M, all_jobs_build as A
    BC = "inferred (bare state code)"
    check("M1 regions_of bare MA unchanged", A.regions_of("MA", "", ""), ["MA"])
    check("M1 geo_of bare MA", M.geo_of(_r(location="MA")), ("MA local", BC))
    check("M1 geo_of bare MA (spaces/parens)", M.geo_of(_r(location=" (MA) ")), ("MA local", BC))
    check("M1 geo_of bare GA remote", M.geo_of(_r(location="GA", remote="True")), ("Remote", BC))
    check("M1 geo_of bare MD remote", M.geo_of(_r(location="MD", remote="True", work_mode="Remote")), ("Remote", BC))
    # R26: bare CA / DE carry no state at all without a US marker (like IN under R8)
    check("M1/R26 bare CA remote: no state", M.geo_of(_r(location="CA", remote="True")), None)
    check("M1/R26 bare DE remote: no state", M.geo_of(_r(location="DE", remote="True", work_mode="Remote")), None)
    check("M1 bare IN is an English word code: no state at all (R8)", M.geo_of(_r(location="IN", remote="True")), None)
    check("M1 proven location kept", M.geo_of(_r(location="Boston, MA")), ("MA local", "location"))
    check("M1 state field is not the bare-code case", M.geo_of(_r(location="MA", state="MA")), ("MA local", "state"))
    check("M1 country field is not the bare-code case", M.geo_of(_r(location="MA", country="United States")),
          ("MA local", "country"))
    check("M1 non-collide bare code stays location", M.geo_of(_r(location="TX", remote="True")), ("Remote", "location"))
    check("M1 basis is weak (inferred prefix)", BC.startswith("inferred"), True)


def test_final_wave_infer_candidate():
    import ma_remote_build as M
    check("M3 blank country remote is a candidate", M.infer_candidate(_r(location="Remote", remote="True")), True)
    check("M3 stated country is not", M.infer_candidate(_r(location="Remote", remote="True", country="Canada")), False)
    import inspect
    check("M3 dead country_class check removed", "country_class(" in inspect.getsource(M.infer_candidate), False)


def _ctx(bucket, basis, posted, source="greenhouse", url="https://boards.greenhouse.io/acme/1", co="Acme", title="Analyst"):
    import ma_remote_build as M
    r = _r(company=co, title=title, posted=posted, source=source, apply_url=url, job_url=url)
    return [bucket, basis, "", "", "", ""] + r


def test_final_wave_collapse_order():
    import ma_remote_build as M_, ma_remote_build as M
    _collapse = M.collapse
    M = type("M", (), {"collapse": staticmethod(
        lambda rows: _collapse(M_.sort_for_collapse(list(rows))))})
    proven = _ctx("MA local", "location", "2026-11-01")
    inferred = _ctx("MA local", "inferred (tenant default)", "2026-11-18")
    keep, n = M.collapse([inferred, proven])
    check("M4 proven beats newer inferred in a bucket", (len(keep), n, keep[0][1]), (1, 1, "location"))
    remote_proven = _ctx("Remote", "country", "2026-11-18")
    ma_inferred = _ctx("MA local", "inferred (employer town)", "2026-11-01")
    keep, _ = M.collapse([remote_proven, ma_inferred])
    check("M4 bucket still first", keep[0][:2], ["MA local", "inferred (employer town)"])  # R5: other-bucket twin lends nothing
    rep = _ctx("MA local", "location", "2026-11-18", source="himalayas", url="https://himalayas.app/jobs/1")
    direct_inf = _ctx("MA local", "inferred (employer town)", "2026-11-01")
    keep, _ = M.collapse([rep, direct_inf])
    check("M4 employer-direct before proven", keep[0][1], "location (via twin)")  # CI-1 borrow, same bucket
    a = _ctx("MA local", "location", "2026-11-01")
    b = _ctx("MA local", "state", "2026-11-18")
    keep, _ = M.collapse([a, b])
    check("M4 newest among proven", keep[0][1], "state")
    keep, n = M.collapse([a, _ctx("MA local", "location", "2026-11-02", title="Other")])
    check("M4 distinct titles both kept", (len(keep), n), (2, 0))


def test_final_wave_bare_spool_cleanup():
    import csv, tempfile, all_jobs_build as A, geo_infer as GI, ma_remote_build as M
    d = tempfile.mkdtemp()
    master = os.path.join(d, "m.csv")
    with open(master, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(A.COLUMNS)
        for i in range(3):
            r = A.blank_row()
            r[A.IDX["company"]], r[A.IDX["title"]], r[A.IDX["location"]] = "Acme", "T%d" % i, "Somewhere %d" % i
            r[A.IDX["job_key"]] = "acme|%d" % i
            w.writerow(r)
    made = []

    Base = GI.BareSpool

    class Spy(Base):
        def __init__(self, eg):
            Base.__init__(self, eg)
            made.append(self)
    calls = []

    def boom(r):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("mid-pass")
        return None
    saved = (M.MASTER, M.OUT_DIR, M.NO_XLSX, M.geo_of, GI.BareSpool)
    M.MASTER, M.OUT_DIR, M.NO_XLSX, M.geo_of, GI.BareSpool = master, d, True, boom, Spy
    raised = ""
    try:
        M.main()
    except RuntimeError as e:
        raised = str(e)
    finally:
        M.MASTER, M.OUT_DIR, M.NO_XLSX, M.geo_of, GI.BareSpool = saved
    check("T4 the pass raised", raised, "mid-pass")
    check("T4 spool dir removed after a mid-pass raise", (len(made), made and os.path.exists(made[0].dir)), (1, False))


def test_final_wave_channel_camel():
    sys.modules.pop("workday_names", None)
    import workday_names as W
    for site in ("LinkedIn", "ZipRecruiter", "GlassDoor", "BroadBean", "Linked_In_Jobs", "eQuest"):
        check(f"T5 channel {site!r} -> tenant", W.company_of("acme", site), "Acme")
    check("T5 spaceless static word", W._is_channel("Linked In", frozenset()), True)
    check("T5 spaceless data-derived", W._is_channel("Lateral Hires", frozenset(["LateralHires"])), True)
    check("T5 a company is not a channel", W.company_of("ngc", "Northrop_Grumman_External_Site"), "Northrop Grumman")
    check("T5 static words never keep the tenant prefix", W.company_of("linkedinsales", "LinkedIn"), "Linkedinsales")


def test_final_wave_new_jobs_remote():
    import new_jobs_build as N, all_jobs_build as A
    def row(**kw):
        r = A.blank_row()
        for k, v in kw.items(): r[A.IDX[k]] = v
        return ["new"] + r
    for loc in ("Telecommuter TX", "Work from home", "Remote", "US_Remote", "Virtual"):
        check(f"M8 new_jobs is_remote {loc!r}", N.is_remote(row(location=loc)), True)
    for loc in ("Boston, MA", "Home Office", "Remoteness Center"):
        check(f"M8 new_jobs not remote {loc!r}", N.is_remote(row(location=loc)), False)
    check("M8 mirrors ajb.is_remote", all(N.is_remote(["n"] + r) == A.is_remote(r) for r in
          (A.blank_row(),)), True)


def test_final_wave_iso3_codes():
    import geo_infer as GI
    eg = GI.EmployerGeo(lambda r: False)
    _tenant(eg, "vwr", 5, "Cambridge, MA")
    _tenant(eg, "vwr", 20, "Cambridge, GBR")
    res = lambda t, loc: eg.resolve_state(_r(company=t, job_key=f"ats|workday|{t}|x", location=loc))
    check("I1 'Cambridge, GBR' is foreign", res("vwr", "Cambridge, GBR"), None)
    check("I1 the employer's Cambridge is now marked abroad", res("vwr", "Cambridge"), None)
    for loc in ("Burlington, CAN", "Braintree, GBR (Ce Braintree Outlet - Coach)", "Grasbrunn, DEU, 85630", "Gurgaon, Haryana, IND"):
        check(f"I1 ISO-3 foreign {loc!r}", bool(GI.foreign_word(loc)), True)
    for loc in ("Boston, MA", "Remote, EST", "USA", "Cambridge (USA)", "CANTON"):
        check(f"I1 not ISO-3 foreign {loc!r}", bool(GI.foreign_word(loc)), False)


def test_r26_ca_in_de_need_us_marker():
    import us_geo as G, remote_us_classify as R
    # R26: CA / IN / DE count via the remote-word and segment-start/-end shapes only
    # with a US marker in the same ;-segment; comma positions are unchanged.
    for sx in ("CA Remote", "Remote - CA", "CA - Remote", "Remote CA", "DE Remote", "Remote - DE", "DE-Remote",
               "IN Remote", "IN-Remote", "CA", "DE", "CA-San Jose", "CA-ON-SITE", "Remote (Germany); DE Remote",
               "CA WOBURN", "Toronto CA", "Telecommuter CA", "Work From Home CA", "Virtual DE"):
        check(f"R26 no state {sx!r}", G.states_in(sx), frozenset())
    for sx, want in [("US CA Remote", {"CA"}), ("CA - Remote, USA", {"CA"}), ("Remote - CA, United States", {"CA"}),
                     ("USA - DE Remote", {"DE"}), ("US-CA-San Jose", {"CA"}), ("San Jose, CA", {"CA"}),
                     ("Indianapolis, IN", {"IN"}), ("Wilmington, DE", {"DE"}), ("Remote, CA", {"CA"}),
                     ("Remote (CA)", {"CA"}), ("San Diego CA, USA", {"CA"}), ("Los Angeles, CA ON-SITE", {"CA"}),
                     ("Remote - CA; Remote - US", set()), ("VIRTUAL-GA", {"GA"}), ("TX - Work from home", {"TX"}),
                     ("MA Remote", {"MA"}), ("Remote - MA", {"MA"}), ("MA", {"MA"}), ("MA WOBURN", {"MA"}),
                     # R26b: rule 8 "<Town> CA" at segment end stays open (the foreign city tier guards it)
                     ("Sacramento CA", {"CA"}), ("San Diego CA", {"CA"}), ("Wilmington DE", {"DE"}),
                     ("Indianapolis IN", set()), ("Telecommuter CA, USA", {"CA"}), ("Homestead CA", {"CA"})]:
        check(f"R26 {sx!r}", G.states_in(sx), frozenset(want))
    check("R26 IN-Remote country case", G.country_class("IN", "IN-Remote", "Indiana"), "FOREIGN")
    check("R26 us_basis 'CA Remote'", R.us_basis("", "", "CA Remote"), "")


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    if FAILED:
        print(f"\n{len(FAILED)} FAILED")
        sys.exit(1)
    print("\nall ok")


if __name__ == "__main__":
    main()
