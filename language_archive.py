"""The Language Archive's CMD records rewritten into the Dublin Core that walden's Repo.py reads (oxjob #3749).

The Language Archive of the Max Planck Institute for Psycholinguistics (https://archive.mpi.nl/oai2, handle prefix 1839)
serves its records as CMD (CLARIN Component Metadata). Its own oai_dc lists everyone in a recording as dc:contributor
and nobody as dc:creator: the researcher beside "Child1 Family" and "Mother Family" (as a family's pseudonyms read), with no roles, and no date
for a session. The CMD record says who is who: an IMDI session (`lat-session`) has Actors with a Role (Researcher,
Participant, Speaker, Consultant ...), a FLAT deposit (`MPI_Bundle`, `MPI_Collection`) has Contributors with Roles.

normalise() replaces the record's CMD with an oai_dc wrapper holding:
- dc:title: ONE title (Repo.py keeps the LAST of repeated dc:title elements, so a second would replace the first): the
  record's Title, else its Name, else one found deeper; placeholders ("Unspecified") never count. A recording or deposit
  (any kind but a collection) whose Name adds to its Title gets "Title (Name)": sessions share generic Titles (270 are
  "Recordings of infant interaction"), and only the Name tells them apart (48,790 of 135K parts shared a title on Title
  alone, 21,400 with the Name; walden binds and mints new records by title);
- dc:creator: only the people the record gives the role Researcher (a role list such as "photographer,collector,
  researcher" counts), by full name, each once, never an anonymised one. Nobody else is copied: participants, speakers
  and their codes are not authors (#3749, RULINGS § 3 "Work types, components"); nor a Researcher whose name the record
  also gives a person it marks anonymised (review v18);
- dc:date: the date that opens the record's Date (a range "1992-08-25/1992-08-26" or a time keeps its first day),
  never "Unspecified";
- dc:description: its descriptions, English first;
- dc:identifier: its handle (https://hdl.handle.net/1839/...), the landing page every copy of it we hold already uses;
- dc:type: dataset (a recording session, a collection of them, a deposit bundle);
- dc:language: the first content language's ISO 639-3 code; dc:publisher: the archive;
- dc:relation: "project: <the record's Project title>", the project it was made for (evidence for the study cut;
  Repo.py takes no URL from it).
Anonymised people: a person the record marks <Anonymized>true</Anonymized> (an Actor or Contributor) is named nowhere we
write. Every text above (the archive's own Title, the Name, descriptions, project text, a title found deeper) loses the
words of that person's names, compared without accents: words of 3+ letters, two-letter names written as names ("Li",
"Bo"; not a common function word such as "De"), and a word with digits whose letters are 3+ ("Ayla2", and "Ayla" in
it). Kept, as the archive's own pseudonyms or no one's name: initials ("J", "JK", "bh"), codes ("P01", "S12"), and words
of a role such names are made of ("Mother Family", "Child1"). A connective left dangling by a removed name ("by", "and"
before a bracket or at an end) goes too. People not marked anonymised are named as the archive names them.
The header (identifier, datestamp, setSpec) is untouched: each record's setSpec names the collection record it sits in,
which walden turns into its parent link.
Records in any other CMD shape still lose their CMD (so no CMD namespace reaches the batch file and shifts the oai_dc
wrapper's prefix) and keep whatever of the above they carry. A record left with no title it can show gets a neutral
one ("Untitled session", "Untitled collection", or one that shows no hidden name, the last digits only), so a later copy
always replaces the earlier (walden drops an untitled record).
The rewrite reads only the record in hand and keeps no history: it hides the names the CURRENT record gives the people
it marks anonymised. If a later copy marks someone anonymised and replaces their name with a code ("P01") but leaves the
earlier name in its own description, the archive's feed shows that name and so does the rewrite, which no longer knows
it (review v17).
A record whose metadata is not CMD at all (the endpoint registered with another metadata prefix) raises: rewriting it
would drop every field, and repo_parsed keeps the first copy of a record forever.
"""
import hashlib
import html
import re
import unicodedata

OAI = "{http://www.openarchives.org/OAI/2.0/}"
OAI_DC = "{http://www.openarchives.org/OAI/2.0/oai_dc/}"
DC = "{http://purl.org/dc/elements/1.1/}"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

# Joins each S3 file's content hash when its records were rewritten (repositories.py save_batch), so a batch saved
# before a change to this rewrite is written again instead of skipped. Bump it when the rewrite changes.
VERSION = "language-archive-dc-30"
# dc-29 (review v30): the words of a name in a script written without spaces ("岚 波" in one FullName, not only a given
# and a family name) are also the name written whole, from any of its words round ("岚波", "波岚"; _closed), for the words
# hidden and for credit; and a text is also read with what stands between two such characters dropped (_holds), so
# "岚 波" does not show the hidden "岚波". No record of the 19 Dec walk changes; the rest is dc-28.
# dc-28 (review v28): a given and a family name in a script written without spaces ("岚" + "波") are also the name
# written whole, either way round ("岚波", "波岚"), in the words hidden from text and in the names compared for credit;
# and a degree after one word is dropped only after a comma, with dots, in capitals, or Jr or Sr ("Ayla Ma" is a
# surname, "Ayla MA" a degree); the rest is dc-27.
# dc-27 (review v27): a researcher's name with an honorific before a one-word anonymised name ("Dr 岚波" and "岚波") is
# withheld, the one-word name matched exactly (_bare_key); the rest is dc-26.
# dc-26 (review v25): written into dc:relation of every record that marks anyone anonymised. The nightly
# (CreateWorksBaseBylines) never fills a study's byline from the records below it when the study's own record carries
# it, so no name a study hides can reach its byline from one of its sessions. It carries the fact only, never a name.
ANONYMISED_MARK = "participants: anonymised"

PUBLISHER = "The Language Archive, Max Planck Institute for Psycholinguistics"
# CMD kinds that are collections (corpora, deposit collections): their Title names them; every other kind is one recording,
# session or bundle, named by Title and Name together
COLLECTION_KINDS = {"lat-corpus", "MPI_Collection", "collection", "DiscAn_TextCorpus", "DiscAn_Project"}
DATE = re.compile(r"^(\d{4}(?:-\d{2}(?:-\d{2})?)?)(?:$|[/T ]|\s*-\s*\d{4})")  # the date a value opens with
# placeholders the archive writes where it knows nothing: never a name or a title
PLACEHOLDER = re.compile(r"(?i)^(unspecified|unknown|anonymi[sz]ed|anonymous|n/?a|none|null|-+|\?+)$")
ROLE_SPLIT = re.compile(r"[,;/]")


def _local(tag):
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def _text(el):
    return re.sub(r"\s+", " ", el.text or "").strip() if el is not None else ""


def _kid(el, name):
    for c in (el if el is not None else ()):
        if _local(c.tag) == name:
            return c
    return None


def _kids(el, name):
    return [c for c in (el if el is not None else ()) if _local(c.tag) == name]


def _real(text):
    """text, or "" when it is a placeholder or holds no letter or digit ("...")."""
    return "" if PLACEHOLDER.match(text or "") or not re.search(r"[^\W_]", text or "") else text


# walden keys a record on its normalized title (libraries/dlt_utils/openalex/dlt/normalize.py normalize_title: the first
# 500 characters lowercased, accents and HTML tags dropped, these words removed, letters and digits kept); a title that
# leaves nothing gets no key and walden drops the record, so it counts as no title here ("A", "In": 2 on the 19 Dec walk).
_KEY_STOPWORDS = re.compile(r"\b(the|a|an|of|to|in|for|on|by|with|at|from|\n)\b")


# a word: a letter or digit, then letters, digits and marks (a name typed with a separate accent, "Re\u0301mi", is one
# word, not "Re" and "mi"; so is a Hebrew name written with its vowel points, or a Devanagari one with its vowel signs);
# text is put in composed form (NFC) first, so both spellings match. Marks are every character Unicode files as a mark
# (categories Mn, Mc, Me), as ranges built once at import (~0.2 s), not a hand-picked list of blocks.
def _mark_ranges():
    ranges, start, prev = [], None, None
    for c in range(0x0300, 0xE01F0):  # no mark lies outside this span
        if unicodedata.category(chr(c)).startswith("M"):
            start, prev = (c if start is None else start), c
        elif start is not None:
            ranges.append((start, prev))
            start = None
    if start is not None:  # the span ends on a mark (U+E01EF)
        ranges.append((start, prev))
    return "".join(re.escape(chr(a)) + ("" if a == b else "-" + re.escape(chr(b))) for a, b in ranges)


MARKS = _mark_ranges()
WORD = re.compile(rf"[^\W_](?:[^\W_]|[{MARKS}])*")


def _keyable(text):
    t = "".join(c for c in unicodedata.normalize("NFD", (text or "")[:500].lower()) if unicodedata.category(c) != "Mn")
    t = _KEY_STOPWORDS.sub("", re.sub(r"<\w+.*?>", "", t))
    return any(c.isalpha() or c.isdigit() for c in t)


def _words(text):
    return WORD.findall(unicodedata.normalize("NFC", (text or "").lower()))


def _within(small, big):
    """small's words, in order, as a run of big's words ("R04Aug27" is within "R04Aug27_001_025"; "1" is not within
    "Session 1992")."""
    a, b = _words(small), _words(big)
    return bool(a) and any(b[i:i + len(a)] == a for i in range(len(b) - len(a) + 1))


# words an anonymised person's name is often made of that name no one ("Mother Family", "Child Speaker"): kept in text
ROLE_WORDS = set("""mother father parent child children kid baby infant girl boy woman man lady gentleman family sister
brother sibling son daughter wife husband grandmother grandfather grandma grandpa granny aunt uncle cousin niece nephew
friend neighbour neighbor teacher pupil student speaker participant informant consultant interviewer interviewee
researcher subject person adult elder caregiver nanny unknown anonymous anonymised anonymized female male""".split())


# two-letter words a short name can share with ordinary text ("de", "in"): a name made of one is not hidden by this word
FUNCTION_WORDS = set("""in at of to on by an as is it or be do go he me my no so up us we if de la le el en et da du di
un im am zu ja ne na se si te ze op om es ik je nu er oh ok""".split())


def _fold(word):
    # reviews v12, v13: compatibility forms first ("ﬁ" is "fi", "Ａ" and "𝐀" are "A"), then case, then the marks a
    # display draws over a letter (Mn, Me); a spacing vowel sign (Mc, as in Devanagari) stays in its word
    t = unicodedata.normalize("NFKD", unicodedata.normalize("NFKD", word or "").casefold())
    return "".join(c for c in t if unicodedata.category(c) not in ("Mn", "Me"))


def _fold_all(text):
    """review v13: the held audit's comparison space, for the last check: _fold, then every mark and every invisible
    format character (zero-width space, soft hyphen, joiners) removed"""
    return "".join(c for c in _fold(text) if not unicodedata.category(c).startswith("M") and unicodedata.category(c) != "Cf")


# dc-25 (review v23, GPT): scripts written without spaces between words (Han, kana, Hangul and its jamo, Thai, Lao,
# Khmer, Myanmar, Tibetan, Javanese, Balinese): a name there runs into the words around it, so it is looked for inside
# the text, not as a word (_holds), and a text that holds one is dropped (_redact). The 19 Dec walk has no such name
_UNSPACED_BLOCKS = ("\u0e00-\u0eff\u0f00-\u0fff\u1000-\u109f\u1100-\u11ff\u1780-\u17ff\u1b00-\u1b7f"
                    "\u3040-\u30ff\u3130-\u318f\u3400-\u4dbf\u4e00-\u9fff\ua960-\ua97f\ua980-\ua9df"
                    "\uac00-\ud7ff\uf900-\ufaff\U00020000-\U0003134f")
# dc-29: their letters and marks only: the punctuation in those blocks ("岚・波", a Tibetan tsheg) stands between words
_THEIR_PUNCTUATION = "".join(c for c in map(chr, [*range(0x0e00, 0x1b80), *range(0x3040, 0x3190), *range(0xa960, 0xa9e0)])
                             if unicodedata.category(c)[0] in "PSZ")
_UNSEGMENTED = re.compile(f"(?:(?![{re.escape(_THEIR_PUNCTUATION)}])[{_UNSPACED_BLOCKS}])")


_BETWEEN = f"(?:(?!{_UNSEGMENTED.pattern})[\\W_])+"  # what can stand between two words of such a script
_RUN = re.compile(f"{_UNSEGMENTED.pattern}+(?:{_BETWEEN}{_UNSEGMENTED.pattern}+)+")
_GAP = re.compile(f"(?<={_UNSEGMENTED.pattern}){_BETWEEN}(?={_UNSEGMENTED.pattern})")


def _closed(name):
    """dc-29 (review v30, GPT): the name with its neighbouring words in a script written without spaces run together,
    begun from each of them in turn ("Dr 岚 波": "Dr 岚波", "Dr 波岚": the record does not say which comes first); []
    when no two such words stand side by side"""
    run = _RUN.search(name or "")
    if not run:
        return []
    words = re.split(_BETWEEN, run.group(0))
    turns = [words[i:] + words[:i] for i in range(min(len(words), 6))]
    return [name[:run.start()] + "".join(t) + name[run.end():] for t in turns]


def _unsegmented(form):
    """a folded word written wholly in such a script, of two characters or more as written (a Hangul syllable folds to
    its jamo, so the count is of the composed form)"""
    letters = re.sub(r"\d+", "", form or "")
    return (len(unicodedata.normalize("NFC", letters)) >= 2
            and all(_UNSEGMENTED.match(c) or unicodedata.category(c).startswith("M") for c in letters))


def _hidden_forms(word):
    """the forms of one word (as written) of an anonymised person's name that are kept out of our text (see the module
    docstring)"""
    w = _fold(word)
    letters = re.sub(r"\d+", "", w)  # review v12: digits of every script ("राम१" is "राम")
    if w in ROLE_WORDS or letters in ROLE_WORDS:
        return set()
    if _unsegmented(w):  # dc-25: a two-character name in such a script is a whole name ("岚波")
        return {w, letters} - {""}
    if w.isalpha():
        name_like = len(word) == 2 and word[0].isupper() and word[1].islower()  # "Li", not "JK" or "bh" (initials)
        return {w} if len(w) >= 3 or (name_like and w not in FUNCTION_WORDS) else set()
    return {w, letters} if len(letters) >= 3 else set()  # "ayla2" and "ayla"; a code ("p01") is a pseudonym


def _shown(text):
    """the text and what a display could make of it (review v11): HTML entities decoded (to four deep; 165 of the
    archive's texts hold one after XML parsing, e.g. "&amp;"), tags dropped, UTF-8 read as Latin-1 undone"""
    out, cur = [text], text
    for _ in range(4):
        cur = html.unescape(cur)
        if cur not in out:
            out.append(cur)
    for x in list(out):
        y = re.sub(r"<[^>]*>", "", x)
        if y not in out:
            out.append(y)
    for x in list(out):
        try:
            y = x.encode("latin-1").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
        if y not in out:
            out.append(y)
    for x in list(out):  # review v13: invisible format characters dropped (a name split by a zero-width space or a
        # soft hyphen shows whole), and compatibility forms composed ("Ⓐⓨⓛⓐ", "Ay²la")
        for y in ("".join(c for c in x if unicodedata.category(c) != "Cf"),):
            for z in (y, unicodedata.normalize("NFKC", y)):
                if z not in out:
                    out.append(z)
    return out


def _is_anonymised(person):
    """review v13: one rule everywhere: the person is anonymised when any Anonymized element of theirs says true"""
    return any(_text(f).lower() == "true" for f in _kids(person, "Anonymized"))


# review v14: a landing URL is written only when it is an opaque handle, hex groups under a numeric prefix, so no URL
# can carry a name. Walk of 19 Dec: 137,065 under 1839, 44 under 12345 (UUIDs; those do not resolve, as before)
OPAQUE_HANDLE = re.compile(r"https://hdl\.handle\.net/[0-9]+/[0-9A-Fa-f]+(?:-[0-9A-Fa-f]+)+")


def _person_names(person):
    """review v14: the text of every name element anywhere under the person, each read whole (a name element holding
    elements, as <Name><GivenName>, counts with all its text), except under a language element: an actor's languages
    carry the names of languages. 19 Dec walk: the names under anonymised people are direct (187,713), under Contact
    (4,427) or a language's (114,282); none holds elements."""
    out, todo = [], [(c, False) for c in person]
    while todo:
        el, lang = todo.pop()
        tag = el.tag.rsplit("}", 1)[-1] if isinstance(el.tag, str) else ""
        lang = lang or "language" in tag.lower()
        if tag in ("FullName", "Name", "GivenName", "FamilyName") and not lang:
            # review v15: the text as XML gives it (no space added where an element splits a word: A<em>y</em>la is
            # "Ayla") and each piece on its own (<GivenName>Ayla</GivenName><FamilyName>Bo</FamilyName> also "Ayla", "Bo")
            parts = [t for t in el.itertext()]
            out.append(re.sub(r"\s+", " ", "".join(parts)).strip())
            out.extend(re.sub(r"\s+", " ", t).strip() for t in parts if t.strip() and len(parts) > 1)
        # review v16: a name element inside a name element is read whole too (<Name><GivenName>A<em>y</em>la</GivenName>
        # <FamilyName>Bo</FamilyName></Name>: "Ayla" as well as "AylaBo")
        todo.extend((c, lang) for c in el)
    return out


def _anonymised_words(component):
    """The forms (_hidden_forms, accents folded) of the names of the people the record marks Anonymized, Actors and
    Contributors, as written and as displayed (_shown). Review v12: every such person under the element given (normalise
    gives the whole CMD, so a second Components container counts too), and every name element each one carries."""
    out = set()
    for a in _walk(component, "Actor") + _walk(component, "Contributor"):
        if _is_anonymised(a):
            # review v15: a placeholder or symbol-only name is dropped after its displayed forms are made, so a name
            # in compatibility characters only (circled letters) still counts as the letters it shows
            # dc-28, dc-29 (reviews v28, v30, GPT): the words of a name in a script written without spaces, run together
            shown = [f for t in _person_names(a) + [f"{g} {f}" for g, f in _given_family(a)] for f in _shown(t)]
            for form in (f for t in shown for f in [t, *_closed(t)] if _real(f)):
                for w in WORD.findall(unicodedata.normalize("NFC", form)):
                    out |= _hidden_forms(w)
    return out


def title_of(component, anon=None):
    """The one title the record carries (see the module docstring). A session's Name is added to its Title only when it
    says more and never when it would add the name of a person the record marks anonymised (179 sessions: "LDB_Lasso"
    stays "LDB_Lasso", never "... (<the person's name> - Lasso)"). Whatever is used, the archive's Title, the Name or a
    title found deeper, is shown without the words of such a name (review v5: the archive's own Titles name anonymised
    people too), and the first that leaves a title walden can key is the record's."""
    anon = _anonymised_words(component) if anon is None else anon
    name, title = (_redact(_real(_text(_kid(component, t))), anon) for t in ("Name", "Title"))
    name, title = (t if _keyable(t) else "" for t in (name, title))
    first = []
    if title and name and _local(component.tag) not in COLLECTION_KINDS:
        if _within(title, name) and not _within(name, title):  # the Name holds the Title, and more
            first = [name]
        elif not _within(name, title):
            first = [f"{title} ({name})"]
    for text in first + [title, name, _deep_title(component, anon)]:
        if _keyable(text):
            return text
    return ""


def _is_hidden(word, hidden):
    w = _fold(word)
    letters = re.sub(r"\d+", "", w)
    return w in hidden or (letters != w and len(letters) >= 3 and letters in hidden)  # "Ayla1" when Ayla is hidden


_DANGLING = "and|und|en|et|y|e|&|with|by|from|of|met|mit|von|van|por|de|par|avec|con"


def _tidy_brackets(text):
    """no empty brackets and no bracket left without its partner ("Story (Ayla)" -> "Story", "Ayla (2001)" -> "2001")"""
    prev = None
    while prev != text:
        prev, text = text, re.sub(r"\(\s*\)|\[\s*\]|\{\s*\}", "", text)
    pairs, keep, stack = {")": "(", "]": "[", "}": "{"}, [True] * len(text), []
    for i, c in enumerate(text):
        if c in "([{":
            stack.append(i)
        elif c in pairs:
            if stack and text[stack[-1]] == pairs[c]:
                stack.pop()
            else:
                keep[i] = False
    for i in stack:
        keep[i] = False
    text = "".join(c for c, k in zip(text, keep) if k)
    prev = None
    while prev != text:  # a connective a removed name leaves at an end or against a bracket
        prev = text
        text = re.sub(rf"(^|[(\[])\s*(?:{_DANGLING})\s+", r"\1", text, flags=re.I)
        text = re.sub(rf"\s+(?:{_DANGLING})\s*($|[)\]])", r"\1", text, flags=re.I)
        text = re.sub(rf"\s+(?:{_DANGLING})\s+(?=[(\[])", " ", text, flags=re.I)
        text = re.sub(r"\(\s*\)|\[\s*\]", "", text)
    text = re.sub(r"([(\[{])\s+", r"\1", re.sub(r"\s+([)\]}])", r"\1", text))
    return re.sub(r"\s{2,}", " ", text).strip(" -/_,;:.")


def _holds(text, hidden):
    """the text shows a hidden word: as this module splits words, or (review v13) as the held audit does, the whole
    text folded first (_fold_all), split on anything not a letter or digit, each word also without its digits"""
    if any(_is_hidden(w, hidden) for w in WORD.findall(unicodedata.normalize("NFC", text or ""))):
        return True
    flat = {_fold_all(h) for h in hidden}
    for w in re.findall(r"[^\W_]+", _fold_all(text or "")):
        letters = re.sub(r"\d+", "", w)
        if w in flat or (letters != w and len(letters) >= 3 and letters in flat):
            return True
    # dc-25: a name in a script written without spaces, inside the text; dc-29: and with the spaces or marks between
    # such characters dropped
    folded = _fold_all(text or "")
    return any(h in f for h in flat if _unsegmented(h) for f in (folded, _GAP.sub("", folded)))


def _redact(text, hidden):
    """text without the words in `hidden` (_anonymised_words), each with the separator after it (before it, at the
    end), brackets left whole: "Snowman/Turkish/Ayla/Cycle1" -> "Snowman/Turkish/Cycle1" when Ayla is an anonymised
    child's name (a made-up name). Text none of whose displayed forms (_shown) holds such a word is returned exactly as
    it was. Review v11: when only a displayed form holds one ("Ay&amp;#108;a", "Ay<b>la</b>"), that form is redacted
    and written instead; text that still shows one after four passes is dropped."""
    cur = text or ""
    for _ in range(4):
        form = next((f for f in _shown(cur) if _holds(f, hidden)), None)
        if form is None:
            return cur
        cur = _redact_plain(form, hidden)
    return "" if any(_holds(f, hidden) for f in _shown(cur)) else cur


def _redact_plain(text, hidden):
    composed = unicodedata.normalize("NFC", text or "")
    parts = re.split(f"({WORD.pattern})", composed)  # separator, word, separator, word, ..., separator
    if not any(_is_hidden(parts[i], hidden) for i in range(1, len(parts), 2)):
        return text or ""
    out = [parts[0]]
    for i in range(1, len(parts), 2):
        if _is_hidden(parts[i], hidden):
            if i + 2 >= len(parts) and len(out) > 1:  # the last word: drop the separator before it
                out[-1] = re.sub(r"[\s/_,;:.-]+$", "", out[-1])
            bracket = re.search(r"[(\[{)\]}].*", parts[i + 1] if i + 1 < len(parts) else "")
            if bracket:  # the separator after it holds a bracket: keep the bracket
                out.append(" " + bracket.group(0))
            continue
        out += [parts[i], parts[i + 1]]
    return _tidy_brackets("".join(out))


def _walk(el, name):
    return [d for d in el.iter() if _local(d.tag) == name] if el is not None else []


def is_researcher(person):
    """A person element (Actor or Contributor) one of whose Role values names the role researcher."""
    for role in _kids(person, "Role"):
        if any(part.strip().lower() == "researcher" for part in ROLE_SPLIT.split(_text(role))):
            return True
    return False


def _name_key(text):
    """a name's folded words in order of their letters ("Quillon, Ayla" and "Ayla Quillon" are one key)"""
    return tuple(sorted(re.findall(r"[^\W_]+", _fold_all(text or ""))))


def _given_family(person):
    """every GivenName and FamilyName side by side (under the person or under one of its elements, never a language's),
    as (given, family)"""
    out, todo = [], [(person, False)]
    while todo:
        el, lang = todo.pop()
        tag = el.tag.rsplit("}", 1)[-1] if isinstance(el.tag, str) else ""
        lang = lang or "language" in tag.lower()
        if not lang:
            given = [re.sub(r"\s+", " ", "".join(c.itertext())).strip() for c in el if _local(c.tag) == "GivenName"]
            family = [re.sub(r"\s+", " ", "".join(c.itertext())).strip() for c in el if _local(c.tag) == "FamilyName"]
            out.extend((g, f) for g in given for f in family if g and f)
        todo.extend((c, lang) for c in el)
    return out


def _whole_names(person):
    """review v19 (both): the names a person is given, whole: every name element (_person_names) and, wherever a
    GivenName and a FamilyName sit side by side (under the person or under one of its elements, never a language's),
    the two together ("Ayla" + "Quillon" is also "Ayla Quillon")"""
    return list(_person_names(person)) + [f"{g} {f}" for g, f in _given_family(person)]


def _credit_names(person):
    """review v20 (GPT): every full name the record gives a person: each FullName and Name element read whole (never a
    language's), and each GivenName with the FamilyName beside it; never a given or a family name alone, so a
    Researcher who only shares a surname with an anonymised person keeps the credit. Placeholders are no name."""
    out, todo = [], [(person, False)]
    while todo:
        el, lang = todo.pop()
        tag = _local(el.tag) if isinstance(el.tag, str) else ""
        lang = lang or "language" in tag.lower()
        if lang:
            continue
        if el is not person and tag in ("FullName", "Name"):
            out.append(re.sub(r"\s+", " ", "".join(el.itertext())).strip())
        given = [re.sub(r"\s+", " ", "".join(c.itertext())).strip() for c in el if _local(c.tag) == "GivenName"]
        family = [re.sub(r"\s+", " ", "".join(c.itertext())).strip() for c in el if _local(c.tag) == "FamilyName"]
        out.extend(f"{g} {f}" for g in given for f in family if g and f)
        todo.extend((c, lang) for c in el)
    return [x for x in out if _real(x)]


def _anonymised_names(metadata):
    """review v18 (GPT): the name keys (_name_key) of every name of every person the record marks anonymised; review
    v19 (both): whole names assembled from their parts too, each as written and as displayed (_shown); dc-29: and with
    the words of a script written without spaces run together (_closed)"""
    return {k for a in _walk(metadata, "Actor") + _walk(metadata, "Contributor") if _is_anonymised(a)
            for t in _whole_names(a) for x in _shown(t) for f in [x, *_closed(x)] for k in [_name_key(f), _bare_key(f)] if k}


# dc-24: a title before a name and a degree after it, dropped for a second key, so "Dr Ayla Quillon" and "Ayla Quillon,
# PhD" are both "Ayla Quillon"; only at the name's two edges, so a word inside a name is never taken for one
_TITLES = {"dr", "prof", "professor", "mr", "mrs", "ms", "miss", "mx", "drs", "dott", "ir", "mag", "dipl"}
_DEGREES = {"phd", "dphil", "mphil", "msc", "ma", "ba", "bsc", "md", "jr", "sr"}


# dc-25 (review v23, Gemini): a dotted degree too, as one word ("Ph.D.", "M.A.") or two ("Ph. D.")
_DEGREE_PAIRS = {("ph", "d"), ("d", "phil"), ("m", "phil"), ("m", "sc"), ("b", "sc"), ("m", "a"), ("b", "a"), ("m", "d")}


def _bare_key(text):
    """the name key (_name_key) of a name with its leading titles and trailing degrees dropped; None when no word is
    left. dc-27 (review v27, GPT): one word too, so "Dr 岚波" is an anonymised "岚波" exactly (a name written without
    spaces is one word); one word only ever matches one word exactly (_held_in never takes one).
    The name is read as space- or comma-separated pieces, each compared without its dots ("Dr.", "Ph.D."), and the
    pieces kept are split into words as _name_key splits them ("A.B. Quillon" keeps "a", "b"). dc-28: a degree that
    would leave one word is dropped only when it is not written as a name is ("Ayla Ma" keeps "ma")"""
    toks = re.findall(r"[,;]|[^\s,;]+", _fold_all(text or ""))
    pieces = [t for t in toks if t not in (",", ";")]
    after_comma = [i > 0 and toks[i - 1] in (",", ";") for i, t in enumerate(toks) if t not in (",", ";")]
    raw = re.findall(r"[^\s,;]+", unicodedata.normalize("NFC", text or ""))  # as written (case kept), piece by piece
    raw = raw if len(raw) == len(pieces) else pieces
    bare = [re.sub(r"[\W_]", "", t) for t in pieces]
    while pieces and bare[0] in _TITLES:
        pieces, bare, after_comma, raw = pieces[1:], bare[1:], after_comma[1:], raw[1:]
    while pieces:
        if bare[-1] in _DEGREES:
            # dc-28 (review v28, Gemini): "Ayla Ma" is a surname, "Ayla MA" a degree: one that would leave one word is
            # dropped only after a comma, written with dots, not written as a name is (capital, then small letters), or
            # Jr or Sr
            word = re.sub(r"[\W_]", "", raw[-1])
            name_like = len(word) >= 2 and word[0].isupper() and word[1:].islower()
            left = [w for t in pieces[:-1] for w in re.findall(r"[^\W_]+", t)]
            if (len(left) == 1 and name_like and not after_comma[-1] and "." not in pieces[-1]
                    and bare[-1] not in ("jr", "sr")):
                break
            pieces, bare, after_comma, raw = pieces[:-1], bare[:-1], after_comma[:-1], raw[:-1]
        elif len(bare) >= 2 and (bare[-2], bare[-1]) in _DEGREE_PAIRS:
            pieces, bare, after_comma, raw = pieces[:-2], bare[:-2], after_comma[:-2], raw[:-2]
        else:
            break
    words = [w for t in pieces for w in re.findall(r"[^\W_]+", t)]
    return tuple(sorted(words)) if words else None


def _held_in(big, small):
    """review v21 (GPT): every word of `small` (two words or more) is among `big`'s, as often: "Ayla Quillon" is within
    "Dr Ayla Quillon", and the other way round; one word alone ("Quillon", a kinship name) never is"""
    if len(small) < 2:
        return False
    have = {}
    for w in big:
        have[w] = have.get(w, 0) + 1
    for w in small:
        if not have.get(w):
            return False
        have[w] -= 1
    return True


def _withheld(names, anon_names):
    """True when any of a person's names, as written or displayed, is an anonymised person's name, holds one whole
    (a title or suffix around it), or is held whole within one"""
    for c in names:
        for f in [y for x in _shown(c) for y in [x, *_closed(x)]]:  # dc-29
            for k in (_name_key(f), _bare_key(f)):  # dc-24: bare of titles and degrees too
                if k and (k in anon_names or any(_held_in(k, x) or _held_in(x, k) for x in anon_names)):
                    return True
    return False


# words a participant is filed under in place of a name ("Mother", "Child of Bo", "Actor 02", "Speaker A")
_ROLE_WORDS = {"actor", "adult", "aunt", "baby", "boy", "brother", "child", "children", "consultant", "contributor", "cousin",
               "daughter", "father", "girl", "grandchild", "grandfather", "grandmother", "husband", "infant", "informant",
               "interviewee", "man", "mother", "neighbor", "neighbour", "nephew", "niece", "parent", "participant",
               "respondent", "sibling", "signer", "singer", "sister", "son", "speaker", "storyteller", "subject", "test",
               "uncle", "wife", "woman"}


def _is_code(name):
    """review v31 (GPT): a participant's code or a test entry, not a person's name: it holds a digit ("P03", "Child1"), or
    opens with a word participants are filed under"""
    first = re.match(r"[^\W\d_]+", name.strip())
    return bool(re.search(r"\d", name)) or bool(first and first.group(0).lower() in _ROLE_WORDS)


def _names_nobody(name):
    """an address, or two to four capitals alone (initials): it may be a researcher's, but it is no name to publish"""
    return "@" in name or bool(re.fullmatch(r"[A-Z](?:[.\s-]*[A-Z]){1,3}\.?", name.strip()))


def researchers(component, anon_names=frozenset()):
    """Names of the people the record gives the role Researcher, in record order, each once. Review v18 (GPT): never a
    name the same record gives a person it marks anonymised (a researcher also listed, anonymised, as a speaker: 4
    records of the walk), in any order of its words. Review v31 (GPT): and never a code. A person one of whose names is
    one is a participant filed under the wrong role, flagged or not, so none of their names is shown."""
    out = []
    for person in _walk(component, "Actor") + _walk(component, "Contributor"):
        if not is_researcher(person) or _is_anonymised(person):
            continue
        full, short = _real(_text(_kid(person, "FullName"))), _real(_text(_kid(person, "Name")))
        given, family = _real(_text(_kid(person, "GivenName"))), _real(_text(_kid(person, "FamilyName")))
        both = " ".join(x for x in (given, family) if x)
        if any(_is_code(x) for x in (full, short, both) if x):
            continue
        name = next((x for x in (full, short, both) if x and not _names_nobody(x)), "")
        # review v20 (GPT): no credit when ANY full name the record gives this Researcher (not only the one shown) is,
        # as written or displayed, a name of a person it marks anonymised; review v21 (GPT): or holds one whole ("Dr
        # Ayla Quillon" and an anonymised "Ayla Quillon"), or is held whole in one
        if name and name not in out and not _withheld([name, *_credit_names(person)], anon_names):
            out.append(name)
    return out


def _descriptions(component):
    """The record's own descriptions, English first: IMDI <descriptions><Description>, FLAT <Description><Description>
    or a plain <Description>, directly under the component. A Project's, an Actor's or a Content's descriptions are not
    the record's (an IMDI session repeats its project's "Ongoing documentation project, 1995 onwards")."""
    found = []
    for c in (component if component is not None else ()):
        if _local(c.tag) == "descriptions":
            found += _kids(c, "Description")
        elif _local(c.tag) == "Description":
            found += _kids(c, "Description") or [c]
    seen, english, other = set(), [], []
    for d in found:
        t = _text(d)
        if not t or t in seen:
            continue
        seen.add(t)
        (english if (d.get(XML_LANG) or "").lower() in ("eng", "en") else other).append(t)
    return english + other


def _language(component):
    for lang in _walk(component, "Content_Language"):
        code = _text(_kid(lang, "Id"))
        m = re.match(r"(?i)^ISO639-3:([a-z]{3})$", code)
        if m:
            return m.group(1).lower()
    return None


# Where a profile keeps no Name or Title directly under its component (the CLARIN NL corpora: VALID, DiscAn, LESLLA,
# Soundbites, D-LUCEA, IPROSLA; ~12K records), its title is the first of these found deeper, in this order, outside
# the parts that describe people, projects, publications, languages or licences. D-LUCEA's sessions have only an id
# ('s124f-3'), which is also the archive's own oai_dc title.
TITLE_TAGS = ["Title", "ResourceTitle", "TextTitle", "Name", "ResourceName", "ResourceShortName", "id"]
NOT_THE_RECORD = re.compile(r"(?i)actor|contributor|creator|person|participant|speaker|facilitator|interviewer|"
                            r"project|publication|language|licen|contact|location|institution|funder|organi[sz]ation|"
                            r"elicitation|file")


def _deep_title(component, anon=frozenset()):
    """a title found deeper in the record, without anonymised names (see title_of), or ""."""
    # SL-TLA records are elicitation materials: their own name is ElicitationMaterialName (their Title is the
    # report they come from)
    own = next((t for t in (_redact(_text(e), anon) for e in _walk(component, "ElicitationMaterialName")
                            if _real(_text(e))) if _keyable(t)), "") if component is not None else ""
    if own:
        return own
    found = {}
    def walk(el):
        for c in el:
            name = _local(c.tag)
            if NOT_THE_RECORD.search(name):
                continue
            if name in TITLE_TAGS and name not in found and _real(_text(c)) and _keyable(_redact(_text(c), anon)):
                found[name] = _redact(_text(c), anon)
            walk(c)
    if component is not None:
        walk(component)
    return next((found[t] for t in TITLE_TAGS if t in found), "")


def project(component):
    """The record's Project: IMDI Project/Title, else Project/Name; FLAT Project/ProjectName."""
    p = _kid(component, "Project")
    return _text(_kid(p, "Title")) or _text(_kid(p, "Name")) or _text(_kid(p, "ProjectName"))


def normalise(record):
    """Rewrite a Language Archive record (an <oai:record> Element) in place; True when it carried CMD metadata."""
    metadata = record.find(f"{OAI}metadata")
    if metadata is None or not len(metadata):
        return False  # a deleted record: header only
    cmd = metadata[0]
    if _local(cmd.tag) != "CMD":
        raise ValueError(f"The Language Archive record {record.findtext(f'{OAI}header/{OAI}identifier')} carries "
                         f"<{_local(cmd.tag)}>, not CMD: register the endpoint with metadataPrefix=cmd")
    header = _kid(cmd, "Header")
    components = _kid(cmd, "Components")
    component = components[0] if components is not None and len(components) else None
    # review v12: the names of every anonymised person anywhere in the record (every record read has one Components
    # with one child; were there more, no name any of them hides is shown)
    anon = _anonymised_words(metadata)  # review v13: every child of the metadata, a second CMD too
    handle = _text(_kid(header, "MdSelfLink"))
    if handle.startswith("hdl:"):
        handle = "https://hdl.handle.net/" + handle[4:]
    date = DATE.match(_text(_kid(component, "Date")))
    fields = [  # anon: kept out of every text we write
        ("title", [t for t in [title_of(component, anon) if component is not None else ""] if t]),
        ("creator", researchers(component, _anonymised_names(metadata))),
        ("description", [_redact(d, anon) for d in _descriptions(component)]),
        ("date", [date.group(1)] if date else []),
        ("type", ["dataset"]),
        ("identifier", [handle] if OPAQUE_HANDLE.fullmatch(handle) else []),  # review v14: an opaque handle only
        ("language", [l for l in [_language(component)] if l]),
        ("publisher", [PUBLISHER]),
        ("relation", [f"project: {p}" for p in [_redact(project(component), anon)] if p]),
    ]
    # review v12: the last word, fail-closed: a text any displayed form of which still holds a hidden name is not written
    fields = [(f, [v for v in vals if not (f in ("title", "description", "relation") and v
                                           and any(_holds(x, anon) for x in _shown(v)))]) for f, vals in fields]
    # dc-26: the fact that the record hides someone, after the check above (a constant, which no hidden name can be part
    # of the meaning of: it is written even when a hidden name is "Participants")
    if anon or any(_is_anonymised(a) for a in _walk(metadata, "Actor") + _walk(metadata, "Contributor")):
        fields = [(f, vals + [ANONYMISED_MARK]) if f == "relation" else (f, vals) for f, vals in fields]
    # reviews v15, v16 (GPT): every record left with no title it can show still gets one, so a later copy always
    # replaces the earlier one (walden drops an untitled record, which would leave the earlier copy, name and all, in
    # place), whatever the archive did to the name: marked it anonymised, replaced it with a pseudonym, or removed it.
    # The fallback passes the same check as every title (an anonymised person called "Session" cannot be shown by it);
    # review v17: the last one is digits only, which no hidden name can be (a name has letters), so one always passes
    if not dict(fields)["title"]:
        kind = "collection" if component is not None and _local(component.tag) in COLLECTION_KINDS else "session"
        rid = record.findtext(f"{OAI}header/{OAI}identifier") or ""
        digits = str(int(hashlib.sha256(rid.encode()).hexdigest()[:15], 16) % 10 ** 10).zfill(10)
        fallback = next((t for t in (f"Untitled {kind}", "Untitled record", "Untitled item", f"Record {digits}", digits)
                         if not any(_holds(x, anon) for x in _shown(t))), "")
        fields[0] = ("title", [fallback] if fallback else [])
    for c in list(metadata):
        metadata.remove(c)
    wrapper = metadata.makeelement(f"{OAI_DC}dc", {})
    for field, values in fields:
        for v in values:
            if v:
                el = wrapper.makeelement(f"{DC}{field}", {})
                el.text = v
                wrapper.append(el)
    metadata.append(wrapper)
    return True
