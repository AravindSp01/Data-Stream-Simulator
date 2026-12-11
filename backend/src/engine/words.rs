//! Built-in, offline word lists used by the field generators.

pub const FIRST_NAMES: &[&str] = &[
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
    "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah", "Charles", "Karen",
    "Aarav", "Priya", "Vivaan", "Ananya", "Arjun", "Diya", "Rohan", "Isha", "Wei", "Mei", "Hiroshi", "Yuki",
    "Carlos", "Sofia", "Mateo", "Valentina", "Lucas", "Emma", "Liam", "Olivia", "Noah", "Ava", "Ethan",
    "Amara", "Kwame", "Fatima", "Omar", "Layla", "Hassan", "Zara", "Lars", "Freya", "Pierre", "Chloe",
    "Giulia", "Marco", "Anna", "Ivan", "Elena", "Dmitri", "Sven", "Ingrid", "Kofi", "Nia", "Raj", "Kavya",
];

pub const LAST_NAMES: &[&str] = &[
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
    "Hernandez", "Lopez", "Wilson", "Anderson", "Taylor", "Thomas", "Moore", "Jackson", "Martin", "Lee",
    "Sharma", "Patel", "Iyer", "Reddy", "Nair", "Gupta", "Wang", "Li", "Zhang", "Chen", "Tanaka", "Sato",
    "Silva", "Santos", "Rossi", "Bianchi", "Müller", "Schmidt", "Dubois", "Moreau", "Ivanov", "Petrov",
    "Okafor", "Mensah", "Haddad", "Khan", "Ali", "Nielsen", "Johansson", "Kowalski", "Novak", "O'Brien",
];

/// city, country, country_code, lat, lon, relative weight
pub const LOCATIONS: &[(&str, &str, &str, f64, f64, f64)] = &[
    ("New York", "United States", "US", 40.7128, -74.0060, 9.0),
    ("Los Angeles", "United States", "US", 34.0522, -118.2437, 6.0),
    ("Chicago", "United States", "US", 41.8781, -87.6298, 4.0),
    ("Houston", "United States", "US", 29.7604, -95.3698, 3.0),
    ("Seattle", "United States", "US", 47.6062, -122.3321, 2.5),
    ("Toronto", "Canada", "CA", 43.6532, -79.3832, 3.0),
    ("Vancouver", "Canada", "CA", 49.2827, -123.1207, 1.5),
    ("Mexico City", "Mexico", "MX", 19.4326, -99.1332, 4.0),
    ("São Paulo", "Brazil", "BR", -23.5505, -46.6333, 5.0),
    ("Buenos Aires", "Argentina", "AR", -34.6037, -58.3816, 2.5),
    ("London", "United Kingdom", "GB", 51.5074, -0.1278, 6.0),
    ("Manchester", "United Kingdom", "GB", 53.4808, -2.2426, 1.5),
    ("Paris", "France", "FR", 48.8566, 2.3522, 4.0),
    ("Berlin", "Germany", "DE", 52.5200, 13.4050, 3.5),
    ("Munich", "Germany", "DE", 48.1351, 11.5820, 1.5),
    ("Madrid", "Spain", "ES", 40.4168, -3.7038, 2.5),
    ("Milan", "Italy", "IT", 45.4642, 9.1900, 2.0),
    ("Amsterdam", "Netherlands", "NL", 52.3676, 4.9041, 1.5),
    ("Stockholm", "Sweden", "SE", 59.3293, 18.0686, 1.0),
    ("Warsaw", "Poland", "PL", 52.2297, 21.0122, 1.5),
    ("Bengaluru", "India", "IN", 12.9716, 77.5946, 6.0),
    ("Mumbai", "India", "IN", 19.0760, 72.8777, 7.0),
    ("Delhi", "India", "IN", 28.7041, 77.1025, 7.0),
    ("Chennai", "India", "IN", 13.0827, 80.2707, 3.0),
    ("Hyderabad", "India", "IN", 17.3850, 78.4867, 3.0),
    ("Singapore", "Singapore", "SG", 1.3521, 103.8198, 2.0),
    ("Tokyo", "Japan", "JP", 35.6762, 139.6503, 7.0),
    ("Osaka", "Japan", "JP", 34.6937, 135.5023, 2.5),
    ("Seoul", "South Korea", "KR", 37.5665, 126.9780, 4.0),
    ("Shanghai", "China", "CN", 31.2304, 121.4737, 6.0),
    ("Shenzhen", "China", "CN", 22.5431, 114.0579, 4.0),
    ("Sydney", "Australia", "AU", -33.8688, 151.2093, 2.5),
    ("Melbourne", "Australia", "AU", -37.8136, 144.9631, 2.0),
    ("Dubai", "United Arab Emirates", "AE", 25.2048, 55.2708, 2.0),
    ("Lagos", "Nigeria", "NG", 6.5244, 3.3792, 4.0),
    ("Nairobi", "Kenya", "KE", -1.2921, 36.8219, 1.5),
    ("Johannesburg", "South Africa", "ZA", -26.2041, 28.0473, 2.0),
    ("Cairo", "Egypt", "EG", 30.0444, 31.2357, 3.0),
    ("Istanbul", "Turkey", "TR", 41.0082, 28.9784, 3.5),
    ("Jakarta", "Indonesia", "ID", -6.2088, 106.8456, 4.5),
];

pub const STREETS: &[&str] = &[
    "Main St", "Oak Ave", "Maple Rd", "Park Lane", "High St", "Station Rd", "Church St", "Lake View",
    "Cedar Blvd", "Hill Rd", "River Walk", "Sunset Ave", "King St", "Queen St", "Market St", "Elm St",
];

pub const EMAIL_DOMAINS: &[&str] = &["gmail.com", "yahoo.com", "outlook.com", "icloud.com", "proton.me", "mail.com", "example.org"];

/// device_type, weight, os options (name, weight), resolutions
pub const DEVICES: &[(&str, f64, &[(&str, f64)], &[&str])] = &[
    ("mobile", 0.58, &[("Android", 0.68), ("iOS", 0.32)], &["390x844", "412x915", "360x800", "393x873", "430x932", "375x667"]),
    ("desktop", 0.36, &[("Windows", 0.70), ("macOS", 0.22), ("Linux", 0.05), ("ChromeOS", 0.03)], &["1920x1080", "1366x768", "1536x864", "2560x1440", "1440x900", "3840x2160"]),
    ("tablet", 0.06, &[("iPadOS", 0.55), ("Android", 0.45)], &["810x1080", "820x1180", "800x1280", "1024x1366"]),
];

pub const BROWSERS: &[(&str, f64)] = &[("Chrome", 0.64), ("Safari", 0.19), ("Edge", 0.05), ("Firefox", 0.03), ("Samsung Internet", 0.03), ("Opera", 0.02), ("App", 0.04)];

pub const OS_VERSIONS: &[(&str, &[&str])] = &[
    ("Android", &["12", "13", "14", "15", "16"]),
    ("iOS", &["16.7", "17.5", "18.2", "18.6", "26.1"]),
    ("iPadOS", &["17.5", "18.2", "26.1"]),
    ("Windows", &["10", "11"]),
    ("macOS", &["13.6", "14.5", "15.2", "26.1"]),
    ("Linux", &["6.8", "6.11"]),
    ("ChromeOS", &["124", "130"]),
];

pub const COMPANIES: &[&str] = &[
    "Acme Corp", "Globex", "Initech", "Umbrella Health", "Stark Industries", "Wayne Logistics", "Hooli",
    "Vandelay Imports", "Soylent Foods", "Cyberdyne Systems", "Tyrell Labs", "Wonka Industries", "Aperture Science",
    "Blue Sun", "Monarch Solutions", "Nimbus Cloud", "Pied Piper", "Gringotts Financial", "Oceanic Freight",
];

pub const JOB_TITLES: &[&str] = &[
    "Software Engineer", "Data Engineer", "Product Manager", "Analyst", "Nurse", "Teacher", "Accountant",
    "Sales Manager", "Designer", "Consultant", "Driver", "Technician", "Operations Lead", "Student", "Retired",
];

pub const ADJECTIVES: &[&str] = &[
    "Classic", "Premium", "Ultra", "Smart", "Eco", "Pro", "Compact", "Wireless", "Organic", "Vintage", "Deluxe",
    "Essential", "Sport", "Urban", "Travel", "Ergonomic", "Portable", "Luxury",
];

pub const NOUNS: &[&str] = &[
    "Headphones", "Sneakers", "Backpack", "Watch", "Jacket", "Blender", "Lamp", "Notebook", "Speaker", "Camera",
    "Sunglasses", "Mug", "Chair", "Keyboard", "Monitor", "T-Shirt", "Bottle", "Charger", "Desk", "Perfume",
];

pub const LOREM: &[&str] = &[
    "lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit", "sed", "do", "eiusmod",
    "tempor", "incididunt", "ut", "labore", "et", "dolore", "magna", "aliqua", "enim", "minim", "veniam",
    "quis", "nostrud", "exercitation", "ullamco", "laboris", "nisi", "aliquip", "commodo", "consequat",
];

pub const COLORS: &[&str] = &["black", "white", "red", "blue", "green", "grey", "navy", "beige", "pink", "yellow"];

pub const CURRENCIES: &[(&str, f64)] = &[("USD", 0.45), ("EUR", 0.2), ("INR", 0.12), ("GBP", 0.08), ("JPY", 0.06), ("BRL", 0.04), ("AUD", 0.05)];

pub const CARD_BRANDS: &[(&str, f64)] = &[("visa", 0.52), ("mastercard", 0.31), ("amex", 0.1), ("rupay", 0.04), ("discover", 0.03)];
