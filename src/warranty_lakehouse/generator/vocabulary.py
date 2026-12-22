"""Word lists for the synthetic data. Every company and person name is invented."""

from decimal import Decimal

BUILDER_STEMS = (
    "Vextral", "Quorrin", "Zambrel", "Thuvane", "Oskelby", "Drennock", "Ilvarra", "Pemstow",
    "Karvell", "Ustrand", "Nycott", "Joskin", "Elthorn", "Marvoly", "Sandrix", "Fyrelle",
    "Hobrand", "Cindrel", "Tavwick", "Rosgard", "Yelmore", "Garnix", "Lunevar", "Peskar",
    "Dovrane", "Athmoor", "Bexlund", "Corvane", "Wimbrell", "Zennick",
)  # fmt: skip
BUILDER_KINDS = ("Homes", "Construction", "Developments", "Residential", "Communities")
BUILDER_SUFFIXES = ("Ltd.", "Inc.")
LICENCE_STATUSES = ("Active", "Suspended", "Expired")

FIRST_NAMES = (
    "Amara", "Bilal", "Chloe", "Daniel", "Elena", "Farid", "Grace", "Hamza", "Ingrid", "Jamal",
    "Keiko", "Liam", "Maya", "Noah", "Olivia", "Priya", "Quentin", "Rosa", "Samir", "Tessa",
    "Umar", "Violet", "Wesley", "Ximena", "Yusuf", "Zoe", "Anders", "Bianca", "Callum", "Dalia",
)  # fmt: skip
LAST_NAMES = (
    "Abbott", "Bergeron", "Chowdhury", "Dubois", "Eriksen", "Fontaine", "Gill", "Hussain",
    "Ivanov", "Jensen", "Kowalski", "Leblanc", "Moreau", "Nguyen", "Okafor", "Patel", "Quigley",
    "Rahman", "Singh", "Tremblay", "Ueda", "Vasquez", "Wong", "Yilmaz", "Zielinski", "Banerjee",
    "Castillo", "Desjardins", "Fraser", "Gagnon",
)  # fmt: skip

STREETS = (
    "Maple Grove Road", "Heron Landing Way", "Birchfield Crescent", "Stonebridge Drive",
    "Larkspur Lane", "Millrace Court", "Foxglove Terrace", "Quarry Hill Road", "Tamarack Trail",
    "Meadowlark Avenue", "Copperleaf Street", "Windrow Place",
)  # fmt: skip

# City, province and the first letter of its postal codes.
CITIES = (
    ("Ottawa", "ON", "K"),
    ("Toronto", "ON", "M"),
    ("Hamilton", "ON", "L"),
    ("London", "ON", "N"),
    ("Calgary", "AB", "T"),
    ("Edmonton", "AB", "T"),
    ("Vancouver", "BC", "V"),
    ("Winnipeg", "MB", "R"),
    ("Halifax", "NS", "B"),
    ("Regina", "SK", "S"),
)
POSTAL_LETTERS = "ABCEGHJKLMNPRSTVXY"

HOME_TYPES = ("DETACHED", "SEMI_DETACHED", "TOWNHOUSE", "CONDO_UNIT")

# Coverage type and the most the warranty pays on one claim under it.
CLAIM_CAPS = {
    "WORKMANSHIP": Decimal("30000.00"),
    "ENVELOPE_AND_SYSTEMS": Decimal("75000.00"),
    "MAJOR_STRUCTURAL": Decimal("250000.00"),
}

# Defect code prefix, category and the description intake staff record.
DEFECTS = (
    ("PLB", "Plumbing", "Leak at supply line fitting"),
    ("ELC", "Electrical", "Circuit trips under normal load"),
    ("HVC", "Heating and cooling", "Uneven heating between floors"),
    ("FND", "Foundation", "Crack in poured foundation wall"),
    ("ROF", "Roofing", "Water entry at roof flashing"),
    ("WND", "Windows and doors", "Window seal failure with condensation"),
    ("INT", "Interior finish", "Drywall nail pops and seam cracks"),
    ("EXT", "Exterior cladding", "Loose or buckled siding panels"),
)
# Severity and the range, in dollars, of the assessed repair cost.
SEVERITIES = (("MINOR", 150, 1200), ("MODERATE", 1200, 9000), ("MAJOR", 9000, 60000))

CASE_ORIGINS = ("Web", "Phone", "Email", "Portal")
CASE_PRIORITIES = ("Low", "Medium", "High")

# Supervisory organization id, name, manager title, staff title and staff head count.
ORGANIZATIONS = (
    ("SUP-1000", "Warranty Operations", "Director, Warranty Operations", "", 0),
    ("SUP-1100", "Claims Intake", "Manager, Claims Intake", "Claims Intake Representative", 6),
    ("SUP-1200", "Claims Assessment", "Manager, Claims Assessment",
     "Warranty Services Representative", 14),
    ("SUP-1300", "Field Inspections", "Manager, Field Inspections", "Field Inspector", 10),
    ("SUP-1400", "Builder Relations", "Manager, Builder Relations", "Builder Relations Advisor", 4),
    ("SUP-1500", "Finance and Payments", "Manager, Finance and Payments", "Payments Analyst", 4),
)  # fmt: skip
TOP_ORGANIZATION = "SUP-1000"
ASSESSMENT_ORGANIZATION = "SUP-1200"
INSPECTION_ORGANIZATION = "SUP-1300"
BUILDER_RELATIONS_ORGANIZATION = "SUP-1400"
FINANCE_ORGANIZATION = "SUP-1500"
