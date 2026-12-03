/*
 * étudiants : GOUTAL Thomas, DESHORMEAUX Vivian
*/

#if defined HAVE_CONFIG_H
#include "config.h"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <unistd.h>
#include <string.h>
#include <math.h>
#include <pthread.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/stat.h>
#include <sys/sem.h>

#include "utils.h"
#include "myassert.h"

#include "client_master.h"


/************************************************************************
 * chaines possibles pour le premier paramètre de la ligne de commande
 ************************************************************************/
#define TK_STOP        "stop"             // arrêter le master
#define TK_HOW_MANY    "howmany"          // combien d'éléments dans l'ensemble
#define TK_MINIMUM     "min"              // valeur minimale de l'ensemble
#define TK_MAXIMUM     "max"              // valeur maximale de l'ensemble
#define TK_EXIST       "exist"            // test d'existence d'un élément, et nombre d'exemplaires
#define TK_SUM         "sum"              // somme de tous les éléments
#define TK_INSERT      "insert"           // insertion d'un élément
#define TK_INSERT_MANY "insertmany"       // insertions de plusieurs éléments aléatoires
#define TK_PRINT       "print"            // debug : demande aux master/workers d'afficher les éléments
#define TK_LOCAL       "local"            // lancer un calcul local (sans master) en multi-thread


/************************************************************************
 * structure stockant les paramètres du client
 * - les infos pour communiquer avec le master
 * - les infos pour effectuer le travail (cf. ligne de commande)
 *   (note : une union permettrait d'optimiser la place mémoire)
 ************************************************************************/
typedef struct {
    // communication avec le master
    //TODO
    int mutClients; //mutex entre clients
    int semSync; //semaphore fin de communication master
    int fdFromMaster; //tube venant du master (lecture)
    int fdToMaster; //tube allant vers le master (ecriture)

    // infos pour le travail à faire (récupérées sur la ligne de commande)
    int order;     // ordre de l'utilisateur (cf. CM_ORDER_* dans client_master.h)
    float elt;     // pour CM_ORDER_EXIST, CM_ORDER_INSERT, CM_ORDER_LOCAL
    int nb;        // pour CM_ORDER_INSERT_MANY, CM_ORDER_LOCAL
    float min;     // pour CM_ORDER_INSERT_MANY, CM_ORDER_LOCAL
    float max;     // pour CM_ORDER_INSERT_MANY, CM_ORDER_LOCAL
    int nbThreads; // pour CM_ORDER_LOCAL
} Data;


/************************************************************************
 * Usage
 ************************************************************************/
static void usage(const char *exeName, const char *message)
{
    fprintf(stderr, "usages : %s <ordre> [[[<param1>] [<param2>] ...]]\n", exeName);
    fprintf(stderr, "   $ %s " TK_STOP "\n", exeName);
    fprintf(stderr, "          arrêt master\n");
    fprintf(stderr, "   $ %s " TK_HOW_MANY "\n", exeName);
    fprintf(stderr, "          combien d'éléments dans l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_MINIMUM "\n", exeName);
    fprintf(stderr, "          plus petite valeur de l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_MAXIMUM "\n", exeName);
    fprintf(stderr, "          plus grande valeur de l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_EXIST " <elt>\n", exeName);
    fprintf(stderr, "          l'élement <elt> est-il présent dans l'ensemble ?\n");
    fprintf(stderr, "   $ %s " TK_SUM "\n", exeName);
    fprintf(stderr, "           somme des éléments de l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_INSERT " <elt>\n", exeName);
    fprintf(stderr, "          ajout de l'élement <elt> dans l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_INSERT_MANY " <nb> <min> <max>\n", exeName);
    fprintf(stderr, "          ajout de <nb> élements (dans [<min>,<max>[) aléatoires dans l'ensemble\n");
    fprintf(stderr, "   $ %s " TK_PRINT "\n", exeName);
    fprintf(stderr, "          affichage trié (dans la console du master)\n");
    fprintf(stderr, "   $ %s " TK_LOCAL " <nbThreads> <elt> <nb> <min> <max>\n", exeName);
    fprintf(stderr, "          combien d'exemplaires de <elt> dans <nb> éléments (dans [<min>,<max>[)\n"
                    "          aléatoires avec <nbThreads> threads\n");

    if (message != NULL)
        fprintf(stderr, "message :\n    %s\n", message);

    exit(EXIT_FAILURE);
}


/************************************************************************
 * Analyse des arguments passés en ligne de commande
 ************************************************************************/
static void parseArgs(int argc, char * argv[], Data *data)
{
    data->order = CM_ORDER_NONE;

    if (argc == 1)
        usage(argv[0], "Il faut préciser une commande");

    // première vérification : la commande est-elle correcte ?
    if (strcmp(argv[1], TK_STOP) == 0)
        data->order = CM_ORDER_STOP;
    else if (strcmp(argv[1], TK_HOW_MANY) == 0)
        data->order = CM_ORDER_HOW_MANY;
    else if (strcmp(argv[1], TK_MINIMUM) == 0)
        data->order = CM_ORDER_MINIMUM;
    else if (strcmp(argv[1], TK_MAXIMUM) == 0)
        data->order = CM_ORDER_MAXIMUM;
    else if (strcmp(argv[1], TK_EXIST) == 0)
        data->order = CM_ORDER_EXIST;
    else if (strcmp(argv[1], TK_SUM) == 0)
        data->order = CM_ORDER_SUM;
    else if (strcmp(argv[1], TK_INSERT) == 0)
        data->order = CM_ORDER_INSERT;
    else if (strcmp(argv[1], TK_INSERT_MANY) == 0)
        data->order = CM_ORDER_INSERT_MANY;
    else if (strcmp(argv[1], TK_PRINT) == 0)
        data->order = CM_ORDER_PRINT;
    else if (strcmp(argv[1], TK_LOCAL) == 0)
        data->order = CM_ORDER_LOCAL;
    else
        usage(argv[0], "commande inconnue");

    // deuxième vérification : nombre de paramètres correct ?
    if ((data->order == CM_ORDER_STOP) && (argc != 2))
        usage(argv[0], TK_STOP " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_HOW_MANY) && (argc != 2))
        usage(argv[0], TK_HOW_MANY " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_MINIMUM) && (argc != 2))
        usage(argv[0], TK_MINIMUM " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_MAXIMUM) && (argc != 2))
        usage(argv[0], TK_MAXIMUM " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_EXIST) && (argc != 3))
        usage(argv[0], TK_EXIST " : il faut un et un seul argument après la commande");
    if ((data->order == CM_ORDER_SUM) && (argc != 2))
        usage(argv[0], TK_SUM " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_INSERT) && (argc != 3))
        usage(argv[0], TK_INSERT " : il faut un et un seul argument après la commande");
    if ((data->order == CM_ORDER_INSERT_MANY) && (argc != 5))
        usage(argv[0], TK_INSERT_MANY " : il faut 3 arguments après la commande");
    if ((data->order == CM_ORDER_PRINT) && (argc != 2))
        usage(argv[0], TK_PRINT " : il ne faut pas d'argument après la commande");
    if ((data->order == CM_ORDER_LOCAL) && (argc != 7))
        usage(argv[0], TK_LOCAL " : il faut 5 arguments après la commande");

    // extraction des arguments
    if (data->order == CM_ORDER_EXIST)
    {
        data->elt = strtof(argv[2], NULL);
    }
    else if (data->order == CM_ORDER_INSERT)
    {
        data->elt = strtof(argv[2], NULL);
    }
    else if (data->order == CM_ORDER_INSERT_MANY)
    {
        data->nb = strtol(argv[2], NULL, 10);
        data->min = strtof(argv[3], NULL);
        data->max = strtof(argv[4], NULL);
        if (data->nb < 1)
            usage(argv[0], TK_INSERT_MANY " : nb doit être strictement positif");
        if (data->max < data->min)
            usage(argv[0], TK_INSERT_MANY " : max ne doit pas être inférieur à min");
    }
    else if (data->order == CM_ORDER_LOCAL)
    {
        data->nbThreads = strtol(argv[2], NULL, 10);
        data->elt = strtof(argv[3], NULL);
        data->nb = strtol(argv[4], NULL, 10);
        data->min = strtof(argv[5], NULL);
        data->max = strtof(argv[6], NULL);
        if (data->nbThreads < 1)
            usage(argv[0], TK_LOCAL " : nbThreads doit être strictement positif");
        if (data->nb < 1)
            usage(argv[0], TK_LOCAL " : nb doit être strictement positif");
        if (data->max <= data->min)
            usage(argv[0], TK_LOCAL " : max ne doit être strictement supérieur à min");
        //faut que je verifie si on a le droit d'ajouter ça -> autorisé, mentionner dans compte rendu
        if(data->nbThreads > data->nb)
            usage(argv[0], TK_LOCAL " : nbThreads doit etre inferieur ou egal à nb");
    }
}


/************************************************************************
 * Partie multi-thread
 ************************************************************************/
//TODO Une structure pour les arguments à passer à un thread (aucune variable globale autorisée)
typedef struct{
    pthread_mutex_t *mutex; //mutex SC

    int *cpt; //compteur occurence tab
    float *tab; //tab

    int begin; //portion tab debut
    int end; //portion tab fin
    int elt; //element recherche
}threadData;

//TODO
// Code commun à tous les threads
// Un thread s'occupe d'une portion du tableau et compte en interne le nombre de fois
// où l'élément recherché est présent dans cette portion. On ajoute alors,
// en section critique, ce nombre au compteur partagé par tous les threads.
// Le compteur partagé est la variable "result" de "lauchThreads".
// A vous de voir les paramètres nécessaires  (aucune variable globale autorisée)
void * codeThread(void * arg)
{
    int occ; //cpt nb occ, pour limiter les acces en section critique
    threadData *data = (threadData *) arg;

    occ=0;
    for(int i=data->begin; i<data->end; i++){
        if(data->tab[i] == data->elt)
            occ++;
    }

    printf("portion = [%d : %d]\n", data->begin, data->end-1);

    //entree SC
    pthread_mutex_lock(data->mutex); 
    *(data->cpt) += occ; //ajout au cpt global
    pthread_mutex_unlock(data->mutex); 
    //sortie SC

    return NULL;
}
//END TODO

void lauchThreads(const Data *data)
{
    //si + de threads que de valeurs dans le tableau


    //TODO déclarations nécessaires : mutex, ...
    int ret;

    //donnees threadData
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
    int result = 0;
    float * tab = ut_generateTab(data->nb, data->min, data->max, 0);  // cf. utils.h
    myassert(tab!=NULL, "alloc tab valeurs");

    //id/datas threads
    pthread_t tabId[data->nbThreads]; //tableau id threads
    threadData tDatas[data->nbThreads]; //tableau datas threads


    //TODO lancement des threads
    for (int i=0; i < data->nbThreads; i++)
    {
        //init champs data
        tDatas[i].mutex = &mutex;
        tDatas[i].cpt = &result;
        tDatas[i].tab = tab;
        //decoupage debut avec une division assez intuitive
        tDatas[i].begin = i * (data->nb / data->nbThreads);
        //fin plus complexe, il faut s'assurer de pas overflow le tab
        //si pas dernier thread : indice final = begin d'apres-1 (ici pas de -1 car dans codeThread on a i<data->end)
        //si dernier thread : indice final = taille tab-1
        tDatas[i].end = (i == data->nbThreads-1) ? data->nb : (i+1) * (data->nb / data->nbThreads);
        tDatas[i].elt = data->elt;

        // et donc on passe un pointeur sur une struct différente chaque fois
        ret = pthread_create(&(tabId[i]), NULL, codeThread, &(tDatas[i]));
        myassert(ret == 0, "lancement threads");
    }

    //TODO attente de la fin des threads
    for (int i=0; i < data->nbThreads; i++)
    {
        ret = pthread_join(tabId[i], NULL);
        myassert(ret == 0, "attente fin threads");
    }

    // résultat (result a été rempli par les threads)
    // affichage du tableau si pas trop gros
    if (data->nb <= 20)
    {
        printf("[");
        for (int i = 0; i < data->nb; i++)
        {
            if (i != 0)
                printf(" ");
            printf("%g", tab[i]);
        }
        printf("]\n");
    }
    // recherche linéaire pour vérifier
    int nbVerif = 0;
    for (int i = 0; i < data->nb; i++)
    {
        if (tab[i] == data->elt)
            nbVerif ++;
    }
    printf("Elément %g présent %d fois (%d attendu)\n", data->elt, result, nbVerif);
    if (result == nbVerif)
        printf("=> ok ! le résultat calculé par les threads est correct\n");
    else
        printf("=> PB ! le résultat calculé par les threads est incorrect\n");

    //TODO libération des ressources
    ret = pthread_mutex_destroy(&mutex);
    myassert(ret == 0, "liberation mutex");

    free(tab);
}


/****************        
********************************************************
 * Partie communication avec le master
 ************************************************************************/
// envoi des données au master
void sendData(const Data *data)
{
    int ret;

    //TODO
 
    if(data->order == CM_ORDER_LOCAL){ //cette instruction concerne pas le master (voir client bis sujet)
        return;
    }
    else{
        // - envoi de l'ordre au master (cf. CM_ORDER_* dans client_master.h)
        ret = write(data->fdToMaster, &data->order, sizeof(int)); //dans tous les autres cas on envoie l'ordre au master
        myassert(ret == sizeof(int), "write order");
    
        // - envoi des paramètres supplémentaires au master (pour CM_ORDER_EXIST,
        //   CM_ORDER_INSERT et CM_ORDER_INSERT_MANY)
        switch (data->order)
        {
        //ces 2 ordres envoient un elements a la suite de l'ordre
        case CM_ORDER_EXIST: 
        case CM_ORDER_INSERT:
            ret = write(data->fdToMaster, &data->elt, sizeof(float));
            myassert(ret == sizeof(float), "write elt insert");
            break;
        //cet ordre envoie 3 valeurs a sa suite
        case CM_ORDER_INSERT_MANY:{
            float randomFloat;

            ret = write(data->fdToMaster, &data->nb, sizeof(int));
            myassert(ret == sizeof(int), "write nb elem insert");
            
            for(int i=0; i<data->nb; i++){
                randomFloat = ut_getAleaFloat(data->min, data->max, 3); // [min,max[, avec 3 decimales (arbitraire)

                ret = write(data->fdToMaster, &randomFloat, sizeof(float));
                myassert(ret == sizeof(float), "write rand elem insert");
            }
            break;
        }
        default:
            break;
        }
    }
    //END TODO
}

// attente de la réponse du master
void receiveAnswer(const Data *data)
{
    int ret;
    int orderResult;

    //TODO
    // - récupération de l'accusé de réception du master (cf. CM_ANSWER_* dans client_master.h)
    ret = read(data->fdFromMaster, &orderResult, sizeof(int));
    myassert(ret == sizeof(int), "read orderResult");

    // - selon l'ordre et l'accusé de réception :
    //      . récupération de données supplémentaires du master si nécessaire
    // - affichage du résultat
    switch (orderResult)
    {
    case CM_ANSWER_STOP_OK:
        printf("Master successfully stopped\n");
        break;
    case CM_ANSWER_HOW_MANY_OK:{ //les accolades servent a rendre locales les variables déclarées
        int distinctElems, elems;

        //le master doit d'abord envoyer nb elements distincts, puis nb total elements
        ret = read(data->fdFromMaster, &distinctElems, sizeof(int));
        myassert(ret == sizeof(int), "read distinctElems");
        ret = read(data->fdFromMaster, &elems, sizeof(int));
        myassert(ret == sizeof(int), "read elems");
        
        printf("There are %d distinct elements and %d total elements\n", distinctElems, elems);
        break;
    }
    case CM_ANSWER_MINIMUM_OK:{
        float min;

        ret = read(data->fdFromMaster, &min, sizeof(float));
        myassert(ret == sizeof(float), "read min");

        printf("The minimum is : %g\n", min);
        break;
    }
    case CM_ANSWER_MINIMUM_EMPTY:
        printf("Couldn't get minimum, the tree is empty\n");
        break;
    case CM_ANSWER_MAXIMUM_OK:{
        float max;

        ret = read(data->fdFromMaster, &max, sizeof(float));
        myassert(ret == sizeof(float), "read max");

        printf("The maximum is : %g\n", max);
        break;
    }
    case CM_ANSWER_MAXIMUM_EMPTY:
        printf("Couldn't get maximum, the tree is empty\n");
        break;     
    case CM_ANSWER_EXIST_YES:{
        int occ;

        ret = read(data->fdFromMaster, &occ, sizeof(int));
        myassert(ret == sizeof(int), "read occ");

        printf("The element %g exists, with %d occurences\n", data->elt, occ);
        break;
    }
    case CM_ANSWER_EXIST_NO:
        printf("The element %g does not exist\n", data->elt);
        break;
    case CM_ANSWER_SUM_OK:{
        float sum;

        ret = read(data->fdFromMaster, &sum, sizeof(float));
        myassert(ret == sizeof(float), "read sum");

        printf("The sum of all elements equals to : %g\n", sum);
        break;
    }
    case CM_ANSWER_INSERT_OK:
        printf("Element %g successfully added\n", data->elt);
        break;
    case CM_ANSWER_INSERT_MANY_OK:
        printf("%d random elements between %g and %g successfully added\n", data->nb, data->min, data->max);
        break;
    default: //pour print_ok les workers s'occupent deja d'afficher le resultat donc on fait rien
        break;
    }

    //END TODO
}

void clientSetup(Data *data){
    int ret;
    key_t key;

    //attente mutex entre clients (avant de recuperer autres semaphores/pipes)
    TRACE0("[client] recuperation mut clients\n");
    key = ftok(CM_KEY_FILE, ID_MUTCLIENTS); 
    myassert(key != -1, "ftok");
    data->mutClients = semget(key, 1, 0); 
    myassert(data->mutClients != -1, "semget clients");

    
    //Recuperation mutex pour entrer en SC
    struct sembuf mutGet = {0, -1, 0};
    ret = semop(data->mutClients, &mutGet, 1);
    myassert(ret != -1, "get clients mutex");
    TRACE0("[client] entrée en SC\n");

    //initialisation champs Data
    //recup semaphore de sync
    TRACE0("[client] récuperation sem de sync\n");
    key = ftok(CM_KEY_FILE, ID_SEMSYNC);
    myassert(key != -1, "ftok");
    data->semSync = semget(key, 1, 0);
    myassert(data->semSync != -1, "semget sync");

    //ouverture tubes
    TRACE0("[client] ouverture tubes\n");
    data->fdFromMaster = open(CM_PIPE_M2C, O_RDONLY);
    myassert(data->fdFromMaster != -1, "open M2C pipe");
    data->fdToMaster = open(CM_PIPE_C2M, O_WRONLY);
    myassert(data->fdToMaster != -1, "open C2M pipe");
}

void clientClean(Data *data){
    int ret;

    //fermeture des tubes (avant de débloquer le master, sinon il peut rouvrir les tubes pendant qu'on les tient encore et lire 0 octet)
    TRACE0("[client] fermeture des tubes\n");
    ret = close(data->fdFromMaster);
    myassert(ret != -1, "close M2C pipe");
    ret = close(data->fdToMaster);
    myassert(ret != -1, "close C2M pipe");

    //sortie sec critique
    TRACE0("[client] sortie de SC\n");
    struct sembuf mutGive = {0, +1, 0};
    ret = semop(data->mutClients, &mutGive, 1);
    myassert(ret != -1, "release clients mutex");

    //déblocage du master (dernier point, hors section critique)
    TRACE0("[client] déblocage du master\n");
    struct sembuf semSyncGive = {0, +1, 0};
    ret = semop(data->semSync, &semSyncGive, 1);
    myassert(ret != -1, "give sync sem");
}


/************************************************************************
 * Fonction principale
 ************************************************************************/
int main(int argc, char * argv[])
{
    Data data;
    parseArgs(argc, argv, &data);

    if (data.order == CM_ORDER_LOCAL)
        lauchThreads(&data);
    else
    {

        //TODO
        // - entrer en section critique :
        //       . pour empêcher que 2 clients communiquent simultanément
        //       . le mutex est déjà créé par le master 
        // - ouvrir les tubes nommés (ils sont déjà créés par le master)
        //       . les ouvertures sont bloquantes, il faut s'assurer que
        //         le master ouvre les tubes dans le même ordre

        clientSetup(&data);

        //END TODO

        sendData(&data);
        receiveAnswer(&data);

        //TODO
        // - sortir de la section critique
        // - libérer les ressources (fermeture des tubes, ...)
        // - débloquer le master grâce à un second sémaphore (cf. ci-dessous)
        //
        // Une fois que le master a envoyé la réponse au client, il se bloque
        // sur un sémaphore ; le dernier point permet donc au master de continuer
        //
        // N'hésitez pas à faire des fonctions annexes ; si la fonction main
        // ne dépassait pas une trentaine de lignes, ce serait bien.

        clientClean(&data);

    }
    
    return EXIT_SUCCESS;
}
