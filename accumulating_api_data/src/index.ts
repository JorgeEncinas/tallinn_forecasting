import axios, { AxiosResponse } from "axios";
import Database from "better-sqlite3";
import https from "https";

// 1. Connect the SQL Database
const db = new Database("./data.db", {
    verbose: console.log
});

// 2. Create the tables for this SQL Database if they don't already exist.
// From https://stackoverflow.com/q/61857380

// I created this table to keep tabs on what page I last processed, in case the loop was interrupted for some reason.
// it allowed me to restart the processing of data from the last page.
const createPageNumberTable = `
    CREATE TABLE IF NOT EXISTS PageNumber(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        page INTEGER NOT NULL, 
        datetime TEXT NOT NULL
    )
`;
// This table is where the API data will be saved.
const createTallinnTable = `
    CREATE TABLE IF NOT EXISTS TallinnData(
        id INTEGER PRIMARY KEY,
        andurid_id INTEGER,
        name VARCHAR(100),
        ts TEXT,
        pir INTEGER,
        in_count INTEGER,
        out_count INTEGER,
        humidity REAL,
        temp REAL
    )
`;
console.log(JSON.stringify(createPageNumberTable))
// Run the creation of these tables. Note that if the tables already exist, we won't re-create them.
db.prepare(createPageNumberTable).run();
db.prepare(createTallinnTable).run();

// 3. Function should retrieve which page it's currently at.
//      OR start a new entry at 1
interface PageNumberRow {
    id: number,
    page: number,
    datetime: string
}
interface TallinnAPIRow {
    id : number,
    andurid_id : number,
    name : string,
    ts : string,
    pir : number,
    in: number,
    out: number,
    humidity: number | null,
    temp : number | null
}

// Select the last page we were working on last time.
let statement1 = db.prepare<[], PageNumberRow>(`
    SELECT * FROM PageNumber ORDER BY datetime DESC LIMIT 1`
)
let pageEntry = statement1.get();
// Just making sure we got one, otherwise I set it to page 1.
let page = pageEntry?.page ?? 1;
// If the page is not 1, then let's move to the next page,
// bc the page we got is the last we actuallyu committed
if (page !== 1) { page = page + 1 }
// How many entries per page. We ask the API to return 1000 rows.
let results_per_page = 1000;

// 4. Do the querying
// From: https://stackoverflow.com/a/47480429
// This function is to wait some seconds between each querying operation.
// I want to prevent the API from rejecting requests, which is an issue I encountered.
const delay = (ms : number) => new Promise(res => setTimeout(res, ms));

// While (2869800 pages / 1000 = 2869.800 => 2870 pages.)
/**
 * Function to insert into the PageNumber table that we just processed one page (and the date in which it happened)
 * @returns The new page number we're at (current page + 1)
 */
const updatePage = () : number => {
    let now = new Date();
    let isoString = now.toISOString();

    db.prepare(`
        INSERT INTO PageNumber(page, datetime)
        VALUES (:page, :isoString)
    `).run({page, isoString});
    return page + 1
}

/**
 * Uses the axios library to perform a GET request to the Tallinn API.
 * 
 * @param page The page number we're at.
 * @param results_per_page How many results to ask for in the API (we used 1000)
 * @returns The API's data for the page requested.
 */
const callAxios = async (page : number, results_per_page : number) => {
    const res : AxiosResponse = await axios.get(
        process.env.URL ?? 
        `https://avaandmed.tallinn.ee/data/?table=andurid_data&page=${page}&per_page=${results_per_page}`,
        {
            httpsAgent: new https.Agent({
                rejectUnauthorized : false
            })
        }
    )
    let data : Array<TallinnAPIRow> = res.data;
    return data
}


// ================================ Querying Process ===============================
//     while page <= 2870 and keep_going (because it starts at 1)
//     a) Query using the page & number of results
//     b) If it fails, retry after 5 seconds.
//          allow up to three retries before canceling (cancel by keep_going)
//          keep_going = False
//     c) If it succeeds,
//          page += 1
//          create a new entry in the pageEntry DB of the last page queried.
//          save one new entry in the DB per each item in the API response. 

/**
 * The loop to query the Tallinn API and save the results to a SQLite database to export the results to CSV at the end.
 * @param testing Whether we're testing the loop or not. I used this to test if the loop worked okay. Stops earlier when set to true
 * @returns nothing. It stores results to a sqlite database
 */
const queryEstonia = async (testing : boolean) => {
    let keep_going = true;
    let attempts = 1;

    while (keep_going === true && page <= 2870) { // There are 2,870 pages when you set it to 1000 results per page.
        try {
            // 1) GET request to the API for the results
            let results : TallinnAPIRow[] = await callAxios(
                page,
                results_per_page
            )
            // Wait 8 seconds to avoid overloading the API
            await delay(8000);
            // Logic for re-trying! If successful (no catch happened), then we re-set attempts to 1
            attempts = 1;
            // If we were testing, we can stop here.
            if(testing) {
                console.log("Process was marked as testing. returning...")
                //console.log(results)
                await delay(5000);
                return;
            }
            // If you were not testing, then let's update the page: write down this one as processed, and get the next page.
            page = updatePage();
            // If you got no results, then let's stop this loop; no point in going further.
            if (results.length < 1) {
                console.log("no results were returned (length < 1)")
                keep_going = false
            } else {
                // If we indeed got results, let's save it to the database.
                console.log("Got results, saving to DB")
                const insertMany = db.transaction((rows: TallinnAPIRow[]) => {
                    for (const row of rows) { // We create an insert statement for each row and run it.
                        db.prepare(`
                            INSERT INTO TallinnData (id, andurid_id, name, ts, pir, in_count, out_count, humidity, temp)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        `).run(
                            row.id,
                            row.andurid_id,
                            row.name,
                            row.ts,
                            row.pir,
                            row.in,
                            row.out,
                            row.humidity,
                            row.temp
                        )
                    }
                });
                insertMany(results)
            }
        } catch(error) {
            // If an error happened (often an API rejection), then let's wait and retry
            console.log(`Something went wrong... Attempt ${attempts}`)
            console.log(error)
            // Waiting 8 seconds.
            await delay(8000);
            // Write down how many attempts we've done. After a certain amount it might be better to stop.
            attempts = attempts + 1
            // Nonetheless I set it to 100 to let it run in the background-
            if (attempts > 100) {
                console.log("Attempts exceed limit. Stopping...")
                keep_going = false;
            }
        }
    }
}

// We create a lambda function here to run our main queryEstonia() loop.
// Between the first parenthesis we write the lambda function, then the second parenthesis is calling it to run.
(async () =>  {
    console.log("Running queryEstonia")
    await queryEstonia(false)
    console.log("Finished process, script exiting (did it work?)")
})();
